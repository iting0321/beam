#!/usr/bin/env python
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Correctness Demo: UnboundedSource & BoundedReadFromUnboundedSource.

This file demonstrates **two distinct read paths** for UnboundedSource
and verifies their correctness end-to-end:

  Path A (SDF, truly unbounded):
      ``Read(UnboundedSource)`` → internally wrapped as a Splittable DoFn
      with ``@unbounded_per_element`` + ``ProcessContinuation.resume()``.
      The pipeline is unbounded.

  Path B (BoundedReadFromUnboundedSource, bounded):
      ``BoundedReadFromUnboundedSource(source, max_num_records=...)``
      or ``Read(source).with_max_num_records(...)``
      Uses simple DoFns (Create → Split → Reshuffle → Read → StripIds).
      The pipeline is bounded.

Implemented sources:
  1. CounterUnboundedSource     — generates [0, N) integers (no dedup)
  2. DedupingUnboundedSource    — duplicates every element (requires dedup)
  3. SplittableCounterSource    — supports split() into multiple sub-sources

Tests cover:
  Section A: UnboundedSource via Read() (SDF path)
  Section B: BoundedReadFromUnboundedSource
  Section C: Checkpoint / resume at reader level
  Section D: Deduplication
  Section E: Splitting
  Section F: Edge cases

Usage:
    python unbounded_source_correctness_demo.py
    python unbounded_source_correctness_demo.py --num_elements=50
"""

import argparse
import logging
import sys
import traceback

import apache_beam as beam
from apache_beam.io.iobase import BoundedReadFromUnboundedSource
from apache_beam.io.iobase import CheckpointMark
from apache_beam.io.iobase import Read
from apache_beam.io.iobase import UnboundedReader
from apache_beam.io.iobase import UnboundedSource
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.transforms.window import FixedWindows
from apache_beam.utils.timestamp import MAX_TIMESTAMP
from apache_beam.utils.timestamp import Timestamp


# ============================================================================
# Source Implementations
# ============================================================================

class CounterCheckpointMark(CheckpointMark):
  """Checkpoint that records how many elements have been consumed."""
  def __init__(self, count=0):
    self.count = count

  def finalize_checkpoint(self):
    pass  # Nothing to ack in this demo source.


class CounterUnboundedReader(UnboundedReader):
  """Reads integers [start, start + num_elements).

  Resumes from checkpoint if provided.
  """

  # --- Lifecycle methods ---

  def __init__(self, source, checkpoint_mark=None):
    self._source = source
    self._start = source.start_value
    self._limit = source.start_value + source.num_elements
    self._count = checkpoint_mark.count if checkpoint_mark else 0
    self._current = None

  def start(self):
    return self._try_read()

  def advance(self):
    return self._try_read()

  def close(self):
    pass

  # --- Current record state ---

  def get_current(self):
    if self._current is None:
      raise StopIteration('Reader has no current element.')
    return self._current

  def get_current_timestamp(self):
    return Timestamp.of(self._current or 0)

  def get_current_record_id(self):
    return str(self._current).encode('utf-8')

  # --- Source-level state ---

  def get_watermark(self):
    pos = self._start + self._count
    if pos >= self._limit:
      return MAX_TIMESTAMP
    return Timestamp.of(pos)

  def get_checkpoint_mark(self):
    return CounterCheckpointMark(self._count)

  def get_current_source(self):
    return self._source

  def get_split_backlog_bytes(self):
    return max(0, (self._limit - self._start) - self._count)

  # --- Internal ---

  def _try_read(self):
    pos = self._start + self._count
    if pos < self._limit:
      self._current = pos
      self._count += 1
      return True
    return False


class CounterUnboundedSource(UnboundedSource):
  """Produces integers [start_value, start_value + num_elements).

  Does not require deduping.
  """
  def __init__(self, num_elements, start_value=0):
    self.num_elements = num_elements
    self.start_value = start_value

  def split(self, desired_num_splits=1, pipeline_options=None):
    return [self]

  def create_reader(self, pipeline_options, checkpoint_mark=None):
    return CounterUnboundedReader(self, checkpoint_mark)

  def requires_deduping(self):
    return False


class SplittableCounterSource(UnboundedSource):
  """Like CounterUnboundedSource, but split() partitions the range
  into sub-sources that each cover a disjoint sub-range.

  Example: SplittableCounterSource(20).split(4) might produce:
    [0..5), [5..10), [10..15), [15..20)
  """
  def __init__(self, num_elements, start_value=0):
    self.num_elements = num_elements
    self.start_value = start_value

  def split(self, desired_num_splits=1, pipeline_options=None):
    if desired_num_splits <= 1 or self.num_elements <= 1:
      return [self]
    chunk = max(1, self.num_elements // desired_num_splits)
    sources = []
    offset = self.start_value
    remaining = self.num_elements
    while remaining > 0:
      n = min(chunk, remaining)
      sources.append(SplittableCounterSource(n, offset))
      offset += n
      remaining -= n
    return sources

  def create_reader(self, pipeline_options, checkpoint_mark=None):
    return CounterUnboundedReader(self, checkpoint_mark)

  def requires_deduping(self):
    return False


class DedupingCheckpointMark(CheckpointMark):
  def __init__(self, count=0):
    self.count = count

  def finalize_checkpoint(self):
    pass


class DedupingUnboundedReader(UnboundedReader):
  """Intentionally emits every element TWICE to verify deduplication.

  Elements: [0, 0, 1, 1, 2, 2, ...]
  Record IDs are based on the value (not the position), so the two
  duplicates share the same ID and should be deduplicated downstream.
  """

  # --- Lifecycle methods ---

  def __init__(self, source, checkpoint_mark=None):
    self._source = source
    self._internal_pos = checkpoint_mark.count if checkpoint_mark else 0
    self._current = None

  def start(self):
    return self._try_read()

  def advance(self):
    return self._try_read()

  def close(self):
    pass

  # --- Current record state ---

  def get_current(self):
    if self._current is None:
      raise StopIteration('No current element.')
    return self._current

  def get_current_timestamp(self):
    return Timestamp.of(self._current or 0)

  def get_current_record_id(self):
    """Same ID for both copies of the same value → deduplication works."""
    return str(self._current).encode('utf-8')

  # --- Source-level state ---

  def get_watermark(self):
    logical = self._internal_pos // 2
    if logical >= self._source.num_elements:
      return MAX_TIMESTAMP
    return Timestamp.of(logical)

  def get_checkpoint_mark(self):
    return DedupingCheckpointMark(self._internal_pos)

  def get_current_source(self):
    return self._source

  def get_split_backlog_bytes(self):
    return max(0, self._source.num_elements * 2 - self._internal_pos)

  # --- Internal ---

  def _try_read(self):
    # We emit 2 * num_elements items total: each value twice.
    if self._internal_pos < self._source.num_elements * 2:
      self._current = self._internal_pos // 2  # 0,0,1,1,2,2,...
      self._internal_pos += 1
      return True
    return False


class DedupingUnboundedSource(UnboundedSource):
  """An UnboundedSource that requires deduping.

  Its reader emits each value twice. With deduping enabled, the pipeline
  should remove duplicates and produce exactly [0, num_elements).
  """
  def __init__(self, num_elements):
    self.num_elements = num_elements

  def split(self, desired_num_splits=1, pipeline_options=None):
    return [self]

  def create_reader(self, pipeline_options, checkpoint_mark=None):
    return DedupingUnboundedReader(self, checkpoint_mark)

  def requires_deduping(self):
    return True


# ============================================================================
# Test Runner
# ============================================================================

class TestRunner:
  """Simple test harness that tracks pass/fail counts."""
  def __init__(self):
    self.passed = 0
    self.failed = 0
    self.errors = []

  def run(self, name, fn):
    print(f'\n--- {name} ---')
    try:
      fn()
      self.passed += 1
      print(f'  PASS')
    except Exception as e:
      self.failed += 1
      self.errors.append((name, e))
      print(f'  FAIL: {e}')
      traceback.print_exc()

  def summary(self):
    total = self.passed + self.failed
    print('\n' + '=' * 60)
    print(f'Results: {self.passed}/{total} passed, {self.failed} failed')
    if self.errors:
      print('\nFailures:')
      for name, err in self.errors:
        print(f'  - {name}: {err}')
    print('=' * 60)
    return self.failed == 0


def run(argv=None):
  parser = argparse.ArgumentParser()
  parser.add_argument(
      '--num_elements', type=int, default=20,
      help='Number of elements (default: 20)')
  known_args, pipeline_args = parser.parse_known_args(argv)
  n = known_args.num_elements

  print('=' * 60)
  print(f'UnboundedSource Correctness Demo  (N={n})')
  print('=' * 60)

  t = TestRunner()

  # ========================================================================
  # Section A: UnboundedSource via Read() — SDF path
  # ========================================================================

  def test_a1_basic_read():
    """Read N integers via SDF and verify all elements present."""
    with TestPipeline(argv=pipeline_args) as p:
      result = p | Read(CounterUnboundedSource(n))
      assert_that(result, equal_to(list(range(n))))
  t.run('A1: Read(CounterUnboundedSource)', test_a1_basic_read)

  def test_a2_read_and_map():
    """Read + Map(x * 3) via SDF path."""
    with TestPipeline(argv=pipeline_args) as p:
      result = (
          p
          | Read(CounterUnboundedSource(n))
          | 'Triple' >> beam.Map(lambda x: x * 3))
      assert_that(result, equal_to([x * 3 for x in range(n)]))
  t.run('A2: Read + Map(x*3)', test_a2_read_and_map)

  def test_a3_read_and_filter():
    """Read + Filter(odd numbers) via SDF path."""
    with TestPipeline(argv=pipeline_args) as p:
      result = (
          p
          | Read(CounterUnboundedSource(n))
          | 'Odd' >> beam.Filter(lambda x: x % 2 == 1))
      assert_that(result, equal_to([x for x in range(n) if x % 2 == 1]))
  t.run('A3: Read + Filter(odd)', test_a3_read_and_filter)

  def test_a4_read_with_windowed_sum():
    """Read + FixedWindow + Sum via SDF path."""
    with TestPipeline(argv=pipeline_args) as p:
      result = (
          p
          | Read(CounterUnboundedSource(n))
          | beam.WindowInto(FixedWindows(max(n, 1)))
          | beam.CombineGlobally(sum).without_defaults())
      assert_that(result, equal_to([sum(range(n))]))
  t.run('A4: Read + Window + Sum', test_a4_read_with_windowed_sum)

  def test_a5_read_with_flatmap():
    """Read + FlatMap (each x produces [x, x+100]) via SDF path."""
    with TestPipeline(argv=pipeline_args) as p:
      result = (
          p
          | Read(CounterUnboundedSource(n))
          | beam.FlatMap(lambda x: [x, x + 100]))
      expected = []
      for x in range(n):
        expected.extend([x, x + 100])
      assert_that(result, equal_to(expected))
  t.run('A5: Read + FlatMap', test_a5_read_with_flatmap)

  def test_a6_read_with_start_offset():
    """Read from a source starting at offset 10."""
    with TestPipeline(argv=pipeline_args) as p:
      result = p | Read(CounterUnboundedSource(n, start_value=10))
      assert_that(result, equal_to(list(range(10, 10 + n))))
  t.run('A6: Read with start offset', test_a6_read_with_start_offset)

  # ========================================================================
  # Section B: BoundedReadFromUnboundedSource
  # ========================================================================

  def test_b1_bounded_read_all():
    """BoundedReadFromUnboundedSource reads exactly N records."""
    with TestPipeline(argv=pipeline_args) as p:
      result = (
          p
          | BoundedReadFromUnboundedSource(
              CounterUnboundedSource(n), max_num_records=n))
      assert_that(result, equal_to(list(range(n))))
  t.run('B1: BoundedRead(max=N)', test_b1_bounded_read_all)

  def test_b2_bounded_read_partial():
    """BoundedReadFromUnboundedSource reads fewer than total."""
    half = max(1, n // 2)
    with TestPipeline(argv=pipeline_args) as p:
      result = (
          p
          | BoundedReadFromUnboundedSource(
              CounterUnboundedSource(n), max_num_records=half))
      assert_that(result, equal_to(list(range(half))))
  t.run('B2: BoundedRead(max=N/2)', test_b2_bounded_read_partial)

  def test_b3_with_max_num_records():
    """Read().with_max_num_records() convenience method."""
    k = min(5, n)
    with TestPipeline(argv=pipeline_args) as p:
      result = (
          p
          | Read(CounterUnboundedSource(n)).with_max_num_records(k))
      assert_that(result, equal_to(list(range(k))))
  t.run('B3: Read().with_max_num_records()', test_b3_with_max_num_records)

  def test_b4_bounded_read_and_map():
    """BoundedRead + Map(x * 10)."""
    with TestPipeline(argv=pipeline_args) as p:
      result = (
          p
          | BoundedReadFromUnboundedSource(
              CounterUnboundedSource(n), max_num_records=n)
          | beam.Map(lambda x: x * 10))
      assert_that(result, equal_to([x * 10 for x in range(n)]))
  t.run('B4: BoundedRead + Map(x*10)', test_b4_bounded_read_and_map)

  def test_b5_bounded_read_overclaim():
    """Request more records than source has → reads only what's available."""
    with TestPipeline(argv=pipeline_args) as p:
      result = (
          p
          | BoundedReadFromUnboundedSource(
              CounterUnboundedSource(n), max_num_records=n * 10))
      assert_that(result, equal_to(list(range(n))))
  t.run('B5: BoundedRead overclaim (max >> N)', test_b5_bounded_read_overclaim)

  def test_b6_bounded_read_with_start_offset():
    """BoundedRead from a source starting at offset 50."""
    with TestPipeline(argv=pipeline_args) as p:
      result = (
          p
          | BoundedReadFromUnboundedSource(
              CounterUnboundedSource(n, start_value=50), max_num_records=n))
      assert_that(result, equal_to(list(range(50, 50 + n))))
  t.run('B6: BoundedRead with start offset', test_b6_bounded_read_with_start_offset)

  # ========================================================================
  # Section C: Checkpoint / Resume at reader level
  # ========================================================================

  def test_c1_checkpoint_resume():
    """Read first half, checkpoint, resume for second half."""
    source = CounterUnboundedSource(n)
    reader = source.create_reader(None)

    first_half = []
    mid = n // 2
    assert reader.start(), 'start() should return True'
    first_half.append(reader.get_current())
    for _ in range(mid - 1):
      assert reader.advance(), 'advance() should return True'
      first_half.append(reader.get_current())

    ckpt = reader.get_checkpoint_mark()
    ckpt.finalize_checkpoint()

    reader2 = source.create_reader(None, ckpt)
    second_half = []
    if reader2.start():
      second_half.append(reader2.get_current())
      while reader2.advance():
        second_half.append(reader2.get_current())

    assert first_half == list(range(mid)), (
        f'First half: {first_half} != {list(range(mid))}')
    assert second_half == list(range(mid, n)), (
        f'Second half: {second_half} != {list(range(mid, n))}')
    combined = first_half + second_half
    assert combined == list(range(n)), (
        f'Combined: {combined} != {list(range(n))}')
    print(f'  First half ({mid}): {first_half[:5]}...')
    print(f'  Checkpoint count: {ckpt.count}')
    print(f'  Second half ({n - mid}): {second_half[:5]}...')
  t.run('C1: Checkpoint and resume', test_c1_checkpoint_resume)

  def test_c2_checkpoint_at_beginning():
    """Checkpoint at count=0, resume reads all elements."""
    source = CounterUnboundedSource(n)
    ckpt = CounterCheckpointMark(0)

    reader = source.create_reader(None, ckpt)
    elements = []
    if reader.start():
      elements.append(reader.get_current())
      while reader.advance():
        elements.append(reader.get_current())

    assert elements == list(range(n)), (
        f'Resume from 0: {elements} != {list(range(n))}')
  t.run('C2: Checkpoint at beginning', test_c2_checkpoint_at_beginning)

  def test_c3_checkpoint_at_end():
    """Checkpoint at count=N, resume reads nothing."""
    source = CounterUnboundedSource(n)
    ckpt = CounterCheckpointMark(n)

    reader = source.create_reader(None, ckpt)
    has_data = reader.start()
    assert not has_data, 'start() should return False when at end'
  t.run('C3: Checkpoint at end', test_c3_checkpoint_at_end)

  # ========================================================================
  # Section D: Deduplication
  # ========================================================================

  def test_d1_dedup_sdf_path():
    """DedupingUnboundedSource via SDF path outputs raw elements (no dedup).

    The SDF path (Read()) does NOT automatically deduplicate — it outputs
    all elements including duplicates. This matches Java's behavior where
    dedup is only applied via Deduplicate in Read.Unbounded.expand().
    Here we verify that the raw output contains all 2*N elements with
    duplicates, and show that windowing + Distinct removes them.
    """
    # Without explicit dedup: all 2*N elements come through
    raw_expected = []
    for i in range(n):
      raw_expected.extend([i, i])
    with TestPipeline(argv=pipeline_args) as p:
      result = p | 'RawRead' >> Read(DedupingUnboundedSource(n))
      assert_that(result, equal_to(raw_expected), label='RawDuplicates')

    # With explicit windowing + dedup: only N unique elements
    with TestPipeline(argv=pipeline_args) as p:
      result = (
          p
          | 'DedupRead' >> Read(DedupingUnboundedSource(n))
          | 'Window' >> beam.WindowInto(FixedWindows(max(n, 1)))
          | 'Dedup' >> beam.Distinct())
      assert_that(result, equal_to(list(range(n))), label='Deduped')
  t.run('D1: Deduping source via SDF (raw + Distinct)', test_d1_dedup_sdf_path)

  def test_d2_dedup_bounded_read():
    """DedupingUnboundedSource via BoundedRead removes duplicates."""
    with TestPipeline(argv=pipeline_args) as p:
      # Source emits 2*n elements (each value duplicated).
      # We ask for 2*n records, but after dedup we should get exactly n.
      result = (
          p
          | BoundedReadFromUnboundedSource(
              DedupingUnboundedSource(n), max_num_records=n * 2))
      assert_that(result, equal_to(list(range(n))))
  t.run('D2: Deduping source via BoundedRead', test_d2_dedup_bounded_read)

  def test_d3_dedup_reader_emits_doubles():
    """Verify at reader level that reader emits each value twice."""
    source = DedupingUnboundedSource(5)
    reader = source.create_reader(None)

    elements = []
    if reader.start():
      elements.append(reader.get_current())
      while reader.advance():
        elements.append(reader.get_current())

    assert elements == [0, 0, 1, 1, 2, 2, 3, 3, 4, 4], (
        f'Expected duplicates: {elements}')

    ids = []
    reader2 = source.create_reader(None)
    if reader2.start():
      ids.append(reader2.get_current_record_id())
      while reader2.advance():
        ids.append(reader2.get_current_record_id())

    # IDs for duplicate pairs should be identical.
    for i in range(0, len(ids), 2):
      assert ids[i] == ids[i + 1], (
          f'Record IDs for pair {i} differ: {ids[i]} != {ids[i+1]}')
    print(f'  Raw output: {elements}')
    print(f'  Record IDs (showing matching pairs): verified')
  t.run('D3: Reader emits duplicates with same ID', test_d3_dedup_reader_emits_doubles)

  # ========================================================================
  # Section E: Splitting
  # ========================================================================

  def test_e1_splittable_source_read():
    """SplittableCounterSource via SDF produces correct results."""
    with TestPipeline(argv=pipeline_args) as p:
      result = p | Read(SplittableCounterSource(n))
      assert_that(result, equal_to(list(range(n))))
  t.run('E1: SplittableCounterSource via SDF', test_e1_splittable_source_read)

  def test_e2_splittable_source_bounded_read():
    """SplittableCounterSource via BoundedRead, which uses SplitFn."""
    with TestPipeline(argv=pipeline_args) as p:
      result = (
          p
          | BoundedReadFromUnboundedSource(
              SplittableCounterSource(n), max_num_records=n))
      assert_that(result, equal_to(list(range(n))))
  t.run('E2: SplittableCounterSource via BoundedRead', test_e2_splittable_source_bounded_read)

  def test_e3_split_produces_disjoint_ranges():
    """Verify split() produces disjoint sub-sources covering [0, N)."""
    source = SplittableCounterSource(n)
    splits = source.split(4)
    all_elements = []
    for sub_source in splits:
      reader = sub_source.create_reader(None)
      if reader.start():
        all_elements.append(reader.get_current())
        while reader.advance():
          all_elements.append(reader.get_current())
      reader.close()

    all_elements.sort()
    assert all_elements == list(range(n)), (
        f'Split coverage: {all_elements} != {list(range(n))}')
    print(f'  Num splits: {len(splits)}')
    for i, s in enumerate(splits):
      print(f'    Split {i}: start={s.start_value}, count={s.num_elements}')
  t.run('E3: split() disjoint coverage', test_e3_split_produces_disjoint_ranges)

  # ========================================================================
  # Section F: Edge Cases
  # ========================================================================

  def test_f1_empty_source_sdf():
    """Empty source via SDF produces 0 elements."""
    with TestPipeline(argv=pipeline_args) as p:
      result = p | Read(CounterUnboundedSource(0))
      assert_that(result, equal_to([]))
  t.run('F1: Empty source (SDF)', test_f1_empty_source_sdf)

  def test_f2_empty_source_bounded_read():
    """Empty source via BoundedRead produces 0 elements."""
    with TestPipeline(argv=pipeline_args) as p:
      result = (
          p
          | BoundedReadFromUnboundedSource(
              CounterUnboundedSource(0), max_num_records=100))
      assert_that(result, equal_to([]))
  t.run('F2: Empty source (BoundedRead)', test_f2_empty_source_bounded_read)

  def test_f3_single_element():
    """Source with exactly 1 element."""
    with TestPipeline(argv=pipeline_args) as p:
      result = p | Read(CounterUnboundedSource(1))
      assert_that(result, equal_to([0]))
  t.run('F3: Single element source', test_f3_single_element)

  def test_f4_bounded_read_max_zero():
    """BoundedRead with max_num_records=0 produces nothing."""
    with TestPipeline(argv=pipeline_args) as p:
      result = (
          p
          | BoundedReadFromUnboundedSource(
              CounterUnboundedSource(n), max_num_records=0))
      assert_that(result, equal_to([]))
  t.run('F4: BoundedRead max=0', test_f4_bounded_read_max_zero)

  def test_f5_watermark_advances():
    """Verify watermark advances correctly during reading."""
    source = CounterUnboundedSource(5)
    reader = source.create_reader(None)

    watermarks = []
    reader.start()
    watermarks.append(reader.get_watermark())
    while reader.advance():
      watermarks.append(reader.get_watermark())

    # Watermarks should be non-decreasing.
    for i in range(1, len(watermarks)):
      assert watermarks[i] >= watermarks[i - 1], (
          f'Watermark decreased: {watermarks[i-1]} > {watermarks[i]}')

    # Final watermark should be MAX_TIMESTAMP (source is exhausted).
    final_wm = reader.get_watermark()
    assert final_wm == MAX_TIMESTAMP, (
        f'Final watermark: {final_wm} != MAX_TIMESTAMP')
    print(f'  Watermarks: {watermarks}')
    print(f'  Final watermark: MAX_TIMESTAMP (correct)')
  t.run('F5: Watermark monotonicity', test_f5_watermark_advances)

  def test_f6_backlog_decreases():
    """Verify split backlog bytes decrease as we read."""
    source = CounterUnboundedSource(10)
    reader = source.create_reader(None)

    backlogs = [reader.get_split_backlog_bytes()]
    reader.start()
    backlogs.append(reader.get_split_backlog_bytes())
    while reader.advance():
      backlogs.append(reader.get_split_backlog_bytes())

    # Backlog should be non-increasing.
    for i in range(1, len(backlogs)):
      assert backlogs[i] <= backlogs[i - 1], (
          f'Backlog increased: {backlogs[i-1]} < {backlogs[i]}')
    assert backlogs[-1] == 0, f'Final backlog should be 0, got {backlogs[-1]}'
    print(f'  Backlogs: {backlogs}')
  t.run('F6: Backlog decreases', test_f6_backlog_decreases)

  def test_f7_timestamps_are_correct():
    """Verify each element's timestamp matches its value."""
    source = CounterUnboundedSource(5)
    reader = source.create_reader(None)

    pairs = []
    reader.start()
    pairs.append((reader.get_current(), reader.get_current_timestamp()))
    while reader.advance():
      pairs.append((reader.get_current(), reader.get_current_timestamp()))

    for value, ts in pairs:
      assert ts == Timestamp.of(value), (
          f'Element {value} has timestamp {ts}, expected {Timestamp.of(value)}')
    print(f'  (value, timestamp): {pairs}')
  t.run('F7: Timestamps match values', test_f7_timestamps_are_correct)

  def test_f8_both_paths_produce_same_result():
    """SDF path and BoundedRead path produce identical results."""
    # SDF path
    sdf_results = []
    with TestPipeline(argv=pipeline_args) as p:
      result = p | 'SDF' >> Read(CounterUnboundedSource(n))
      # Collect elements via a side output trick: use assert_that
      assert_that(result, equal_to(list(range(n))), label='SDF')

    # BoundedRead path
    with TestPipeline(argv=pipeline_args) as p:
      result = (
          p
          | 'Bounded' >> BoundedReadFromUnboundedSource(
              CounterUnboundedSource(n), max_num_records=n))
      assert_that(result, equal_to(list(range(n))), label='Bounded')
    print(f'  Both paths produced {list(range(min(n, 5)))}...')
  t.run('F8: SDF vs BoundedRead same result', test_f8_both_paths_produce_same_result)

  # ========================================================================
  # Summary
  # ========================================================================
  success = t.summary()
  return 0 if success else 1


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.WARNING)
  sys.exit(run())
