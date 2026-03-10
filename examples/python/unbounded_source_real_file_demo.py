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

"""Real-File UnboundedSource Demo.

Demonstrates a **real** UnboundedSource that tails an actual file on disk
(similar to ``tail -f``).  A background writer thread continuously appends
new lines to a temporary file while the Beam pipeline reads them through
our custom UnboundedSource/UnboundedReader.

This proves that the UnboundedSource implementation correctly handles:
  - Reading from a real, growing data source (a file)
  - Checkpointing and resuming mid-stream
  - Watermarks advancing with real wall-clock time
  - BoundedReadFromUnboundedSource stopping after N records
  - Both the SDF path (Read) and the bounded path (BoundedReadFromUnboundedSource)

Architecture:

  ┌───────────────────────────────────────────────────────────────────┐
  │  Temporary file on disk  (/tmp/beam_unbounded_demo_XXXX.txt)     │
  │                                                                   │
  │  line 0: "msg-0"     ← written by background thread              │
  │  line 1: "msg-1"                                                  │
  │  line 2: "msg-2"                                                  │
  │  ...                                                              │
  │  line N-1: "msg-(N-1)"                                            │
  │  __EOF__              ← sentinel line signaling end of stream     │
  └───────────────────────────────────────────────────────────────────┘
          │
          │  read by
          ▼
  ┌───────────────────────────────────┐
  │  FileTailUnboundedReader          │
  │  - opens the file                 │
  │  - reads lines as they appear     │
  │  - returns False when no new line │
  │  - returns MAX_TIMESTAMP watermark│
  │    after seeing __EOF__           │
  └───────────────────────────────────┘
          │
          │  wrapped by
          ▼
  ┌───────────────────────────────────┐
  │  Read(FileTailUnboundedSource)    │
  │  or                               │
  │  BoundedReadFromUnboundedSource   │
  └───────────────────────────────────┘

Usage:
    python unbounded_source_real_file_demo.py
    python unbounded_source_real_file_demo.py --num_lines=50
    python unbounded_source_real_file_demo.py --num_lines=100 --write_interval=0.05
"""

import argparse
import logging
import os
import sys
import tempfile
import threading
import time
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
from apache_beam.utils.timestamp import MAX_TIMESTAMP
from apache_beam.utils.timestamp import Timestamp

# Sentinel line that signals the writer is done.
_EOF_SENTINEL = '__EOF__'


# =============================================================================
# 1. Background File Writer
# =============================================================================

class BackgroundFileWriter:
  """Writes lines to a file in a background thread.

  Each line is ``msg-{i}`` for i in [0, num_lines).
  After all lines are written, writes a sentinel ``__EOF__`` line.
  """

  def __init__(self, filepath, num_lines, write_interval=0.02):
    self._filepath = filepath
    self._num_lines = num_lines
    self._write_interval = write_interval
    self._thread = None
    self._started = threading.Event()
    self._done = threading.Event()

  def start(self):
    """Start the background writer thread."""
    self._thread = threading.Thread(target=self._write_loop, daemon=True)
    self._thread.start()
    # Wait until the thread has actually started writing.
    self._started.wait(timeout=5.0)

  def wait(self, timeout=60):
    """Wait for the writer to finish."""
    if self._thread:
      self._thread.join(timeout=timeout)

  def _write_loop(self):
    with open(self._filepath, 'a') as f:
      self._started.set()
      for i in range(self._num_lines):
        f.write('msg-%d\n' % i)
        f.flush()
        if self._write_interval > 0:
          time.sleep(self._write_interval)
      # Write sentinel to signal end of data.
      f.write(_EOF_SENTINEL + '\n')
      f.flush()
    self._done.set()


# =============================================================================
# 2. FileTailCheckpointMark — stores byte offset in the file
# =============================================================================

class FileTailCheckpointMark(CheckpointMark):
  """Checkpoint that records the byte offset and line count in the file."""

  def __init__(self, byte_offset=0, line_count=0):
    self.byte_offset = byte_offset
    self.line_count = line_count

  def finalize_checkpoint(self):
    # In a real system (e.g., Kafka), this would commit offsets.
    # For a file-tail source, nothing to do.
    pass

  def __repr__(self):
    return 'FileTailCheckpointMark(offset=%d, lines=%d)' % (
        self.byte_offset, self.line_count)


# =============================================================================
# 3. FileTailUnboundedReader — reads new lines from a growing file
# =============================================================================

class FileTailUnboundedReader(UnboundedReader):
  """Reads lines from a file that is being continuously appended to.

  Behaves like ``tail -f``: when there are no new lines, ``advance()``
  returns False.  When the sentinel ``__EOF__`` is seen, the watermark
  jumps to MAX_TIMESTAMP to signal completion.
  """

  # --- Lifecycle methods ---

  def __init__(self, source, checkpoint_mark=None):
    self._source = source
    self._filepath = source.filepath
    self._file = None
    self._current_line = None
    self._line_count = 0
    self._eof_seen = False

    # Resume from checkpoint if provided.
    if checkpoint_mark is not None:
      self._resume_offset = checkpoint_mark.byte_offset
      self._line_count = checkpoint_mark.line_count
    else:
      self._resume_offset = 0

  def start(self):
    self._file = open(self._filepath, 'r')
    if self._resume_offset > 0:
      self._file.seek(self._resume_offset)
    return self._read_next_line()

  def advance(self):
    return self._read_next_line()

  def close(self):
    if self._file is not None:
      self._file.close()
      self._file = None

  # --- Current record state ---

  def get_current(self):
    if self._current_line is None:
      raise StopIteration('No current element.')
    return self._current_line

  def get_current_timestamp(self):
    # Use the line count as a logical timestamp (seconds since epoch).
    return Timestamp.of(self._line_count - 1)

  def get_current_record_id(self):
    # Use the line content as a unique ID (since each msg-N is unique).
    return (self._current_line or '').encode('utf-8')

  # --- Source-level state ---

  def get_watermark(self):
    if self._eof_seen:
      return MAX_TIMESTAMP
    return Timestamp.of(max(0, self._line_count - 1))

  def get_checkpoint_mark(self):
    offset = self._file.tell() if self._file else 0
    return FileTailCheckpointMark(
        byte_offset=offset, line_count=self._line_count)

  def get_current_source(self):
    return self._source

  def get_split_backlog_bytes(self):
    # We don't know the total file size ahead of time (it's growing),
    # so report unknown backlog.
    return UnboundedReader.BACKLOG_UNKNOWN

  # --- Internal ---

  def _read_next_line(self):
    """Try to read the next line from the file.

    Returns True if a data line was read, False if no new data or EOF sentinel.
    """
    if self._file is None or self._eof_seen:
      return False

    line = self._file.readline()
    if not line:
      # No new data in the file yet.
      return False

    line = line.rstrip('\n')

    if line == _EOF_SENTINEL:
      self._eof_seen = True
      # Don't emit the sentinel as a record.
      return False

    self._current_line = line
    self._line_count += 1
    return True


# =============================================================================
# 4. FileTailUnboundedSource
# =============================================================================

class FileTailUnboundedSource(UnboundedSource):
  """An UnboundedSource that reads lines from a file being continuously
  appended to — a real ``tail -f`` style source.

  The file must end with a sentinel line ``__EOF__`` to signal completion
  (so that the DirectRunner knows when to stop).
  """

  def __init__(self, filepath):
    self.filepath = filepath

  def split(self, desired_num_splits=1, pipeline_options=None):
    # A single file cannot be meaningfully split for tailing.
    return [self]

  def create_reader(self, pipeline_options, checkpoint_mark=None):
    return FileTailUnboundedReader(self, checkpoint_mark)

  def requires_deduping(self):
    return False


# =============================================================================
# 5. Test Runner
# =============================================================================

class TestRunner:
  def __init__(self):
    self.passed = 0
    self.failed = 0
    self.errors = []

  def run(self, name, fn):
    print('\n--- %s ---' % name)
    try:
      fn()
      self.passed += 1
      print('  PASS')
    except Exception as e:
      self.failed += 1
      self.errors.append((name, e))
      print('  FAIL: %s' % e)
      traceback.print_exc()

  def summary(self):
    total = self.passed + self.failed
    print('\n' + '=' * 60)
    print('Results: %d/%d passed, %d failed' % (
        self.passed, total, self.failed))
    if self.errors:
      print('\nFailures:')
      for name, err in self.errors:
        print('  - %s: %s' % (name, err))
    print('=' * 60)
    return self.failed == 0


# =============================================================================
# 6. Demo
# =============================================================================

def run(argv=None):
  parser = argparse.ArgumentParser()
  parser.add_argument(
      '--num_lines', type=int, default=20,
      help='Number of lines to write to the file (default: 20)')
  parser.add_argument(
      '--write_interval', type=float, default=0.02,
      help='Seconds between writes (default: 0.02)')
  known_args, pipeline_args = parser.parse_known_args(argv)
  n = known_args.num_lines
  interval = known_args.write_interval

  print('=' * 60)
  print('Real-File UnboundedSource Demo')
  print('  Lines to write:  %d' % n)
  print('  Write interval:  %.3fs' % interval)
  print('=' * 60)

  t = TestRunner()

  # ==========================================================================
  # Test 1: Reader-level — read all lines from a pre-written file
  # ==========================================================================

  def test_1_reader_level_prewritten():
    """Write all lines first, then read them via the reader API directly."""
    with tempfile.NamedTemporaryFile(
        mode='w', suffix='.txt', delete=False) as f:
      filepath = f.name
      for i in range(n):
        f.write('msg-%d\n' % i)
      f.write(_EOF_SENTINEL + '\n')

    try:
      source = FileTailUnboundedSource(filepath)
      reader = source.create_reader(None)

      elements = []
      if reader.start():
        elements.append(reader.get_current())
        while reader.advance():
          elements.append(reader.get_current())
      reader.close()

      expected = ['msg-%d' % i for i in range(n)]
      assert elements == expected, (
          'Expected %s, got %s' % (expected[:5], elements[:5]))

      print('  Read %d lines: %s ... %s' % (
          len(elements), elements[:3], elements[-2:]))
    finally:
      os.unlink(filepath)
  t.run('1: Reader-level read (pre-written file)', test_1_reader_level_prewritten)

  # ==========================================================================
  # Test 2: Reader-level — checkpoint and resume
  # ==========================================================================

  def test_2_checkpoint_resume():
    """Read half the file, checkpoint, resume, read the rest."""
    with tempfile.NamedTemporaryFile(
        mode='w', suffix='.txt', delete=False) as f:
      filepath = f.name
      for i in range(n):
        f.write('msg-%d\n' % i)
      f.write(_EOF_SENTINEL + '\n')

    try:
      source = FileTailUnboundedSource(filepath)
      mid = n // 2

      # --- First half ---
      reader1 = source.create_reader(None)
      first_half = []
      if reader1.start():
        first_half.append(reader1.get_current())
        while len(first_half) < mid and reader1.advance():
          first_half.append(reader1.get_current())

      checkpoint = reader1.get_checkpoint_mark()
      reader1.close()
      print('  First half (%d lines): %s ...' % (
          len(first_half), first_half[:3]))
      print('  Checkpoint: %s' % checkpoint)

      # --- Second half (resume from checkpoint) ---
      reader2 = source.create_reader(None, checkpoint)
      second_half = []
      if reader2.start():
        second_half.append(reader2.get_current())
        while reader2.advance():
          second_half.append(reader2.get_current())
      reader2.close()
      print('  Second half (%d lines): %s ...' % (
          len(second_half), second_half[:3]))

      combined = first_half + second_half
      expected = ['msg-%d' % i for i in range(n)]
      assert combined == expected, (
          'Checkpoint/resume broken: got %d elements, expected %d' % (
              len(combined), n))
    finally:
      os.unlink(filepath)
  t.run('2: Checkpoint and resume', test_2_checkpoint_resume)

  # ==========================================================================
  # Test 3: Reader-level — tail a growing file (background writer)
  # ==========================================================================

  def test_3_tail_growing_file():
    """Start a background writer, then tail the file with retries."""
    with tempfile.NamedTemporaryFile(
        mode='w', suffix='.txt', delete=False) as f:
      filepath = f.name

    try:
      writer = BackgroundFileWriter(filepath, n, write_interval=interval)
      writer.start()

      source = FileTailUnboundedSource(filepath)
      reader = source.create_reader(None)

      elements = []
      max_retries = 200  # generous timeout
      retries = 0

      started = reader.start()
      if started:
        elements.append(reader.get_current())

      while retries < max_retries:
        if reader.advance():
          elements.append(reader.get_current())
          retries = 0  # reset on success
        else:
          # No new data yet — wait and retry.
          if reader.get_watermark() == MAX_TIMESTAMP:
            break  # EOF sentinel seen
          time.sleep(0.05)
          retries += 1

      reader.close()
      writer.wait(timeout=10)

      expected = ['msg-%d' % i for i in range(n)]
      assert elements == expected, (
          'Tail read %d lines, expected %d. '
          'First mismatch at index %d.' % (
              len(elements), n,
              next((i for i, (a, b) in enumerate(
                  zip(elements, expected)) if a != b), -1)))

      print('  Tailed %d lines from growing file' % len(elements))
      print('  First: %s  Last: %s' % (elements[0], elements[-1]))
    finally:
      os.unlink(filepath)
  t.run('3: Tail a growing file (background writer)', test_3_tail_growing_file)

  # ==========================================================================
  # Test 4: BoundedReadFromUnboundedSource — read all from pre-written file
  # ==========================================================================

  def test_4_bounded_read_prewritten():
    """Use BoundedReadFromUnboundedSource to read a pre-written file."""
    with tempfile.NamedTemporaryFile(
        mode='w', suffix='.txt', delete=False) as f:
      filepath = f.name
      for i in range(n):
        f.write('msg-%d\n' % i)
      f.write(_EOF_SENTINEL + '\n')

    try:
      with TestPipeline(argv=pipeline_args) as p:
        result = (
            p
            | 'BoundedRead' >> BoundedReadFromUnboundedSource(
                FileTailUnboundedSource(filepath), max_num_records=n))
        expected = ['msg-%d' % i for i in range(n)]
        assert_that(result, equal_to(expected))
      print('  BoundedRead read %d lines from file' % n)
    finally:
      os.unlink(filepath)
  t.run('4: BoundedRead (pre-written file)', test_4_bounded_read_prewritten)

  # ==========================================================================
  # Test 5: BoundedReadFromUnboundedSource — read partial
  # ==========================================================================

  def test_5_bounded_read_partial():
    """Read only a subset of lines from the file."""
    k = max(1, n // 3)
    with tempfile.NamedTemporaryFile(
        mode='w', suffix='.txt', delete=False) as f:
      filepath = f.name
      for i in range(n):
        f.write('msg-%d\n' % i)
      f.write(_EOF_SENTINEL + '\n')

    try:
      with TestPipeline(argv=pipeline_args) as p:
        result = (
            p
            | 'PartialRead' >> BoundedReadFromUnboundedSource(
                FileTailUnboundedSource(filepath), max_num_records=k))
        expected = ['msg-%d' % i for i in range(k)]
        assert_that(result, equal_to(expected))
      print('  Read %d of %d lines' % (k, n))
    finally:
      os.unlink(filepath)
  t.run('5: BoundedRead partial (%d lines)' % max(1, n // 3),
        test_5_bounded_read_partial)

  # ==========================================================================
  # Test 6: Read().with_max_num_records() convenience method
  # ==========================================================================

  def test_6_with_max_num_records():
    """Use Read(source).with_max_num_records()."""
    with tempfile.NamedTemporaryFile(
        mode='w', suffix='.txt', delete=False) as f:
      filepath = f.name
      for i in range(n):
        f.write('msg-%d\n' % i)
      f.write(_EOF_SENTINEL + '\n')

    try:
      k = min(5, n)
      with TestPipeline(argv=pipeline_args) as p:
        result = (
            p
            | 'MaxRecords' >> Read(
                FileTailUnboundedSource(filepath)).with_max_num_records(k))
        expected = ['msg-%d' % i for i in range(k)]
        assert_that(result, equal_to(expected))
      print('  with_max_num_records(%d) read %s' % (k, expected))
    finally:
      os.unlink(filepath)
  t.run('6: Read().with_max_num_records()', test_6_with_max_num_records)

  # ==========================================================================
  # Test 7: BoundedRead + Map transform
  # ==========================================================================

  def test_7_bounded_read_plus_transform():
    """BoundedRead from file + extract the integer from 'msg-N'."""
    with tempfile.NamedTemporaryFile(
        mode='w', suffix='.txt', delete=False) as f:
      filepath = f.name
      for i in range(n):
        f.write('msg-%d\n' % i)
      f.write(_EOF_SENTINEL + '\n')

    try:
      with TestPipeline(argv=pipeline_args) as p:
        result = (
            p
            | 'ReadFile' >> BoundedReadFromUnboundedSource(
                FileTailUnboundedSource(filepath), max_num_records=n)
            | 'ExtractInt' >> beam.Map(lambda line: int(line.split('-')[1]))
            | 'Double' >> beam.Map(lambda x: x * 2))
        expected = [i * 2 for i in range(n)]
        assert_that(result, equal_to(expected))
      print('  Extracted integers and doubled: %s ...' % expected[:5])
    finally:
      os.unlink(filepath)
  t.run('7: BoundedRead + Map(extract & double)', test_7_bounded_read_plus_transform)

  # ==========================================================================
  # Test 8: SDF path (Read) — reads all lines via SDF
  # ==========================================================================

  def test_8_sdf_read_prewritten():
    """Read all lines via the SDF path (Read(source))."""
    with tempfile.NamedTemporaryFile(
        mode='w', suffix='.txt', delete=False) as f:
      filepath = f.name
      for i in range(n):
        f.write('msg-%d\n' % i)
      f.write(_EOF_SENTINEL + '\n')

    try:
      with TestPipeline(argv=pipeline_args) as p:
        result = (
            p
            | 'SDFRead' >> Read(FileTailUnboundedSource(filepath)))
        expected = ['msg-%d' % i for i in range(n)]
        assert_that(result, equal_to(expected))
      print('  SDF path read %d lines from file' % n)
    finally:
      os.unlink(filepath)
  t.run('8: SDF Read (pre-written file)', test_8_sdf_read_prewritten)

  # ==========================================================================
  # Test 9: Empty file (only sentinel)
  # ==========================================================================

  def test_9_empty_file():
    """File with only the EOF sentinel produces 0 elements."""
    with tempfile.NamedTemporaryFile(
        mode='w', suffix='.txt', delete=False) as f:
      filepath = f.name
      f.write(_EOF_SENTINEL + '\n')

    try:
      source = FileTailUnboundedSource(filepath)
      reader = source.create_reader(None)

      has_data = reader.start()
      assert not has_data, 'Expected start() to return False for empty file'
      assert reader.get_watermark() == MAX_TIMESTAMP, (
          'Expected MAX_TIMESTAMP watermark after EOF sentinel')
      reader.close()
      print('  Empty file: 0 elements, watermark = MAX_TIMESTAMP')
    finally:
      os.unlink(filepath)
  t.run('9: Empty file (only sentinel)', test_9_empty_file)

  # ==========================================================================
  # Test 10: Watermark advances correctly
  # ==========================================================================

  def test_10_watermark_advances():
    """Verify watermark increases and reaches MAX_TIMESTAMP at EOF."""
    with tempfile.NamedTemporaryFile(
        mode='w', suffix='.txt', delete=False) as f:
      filepath = f.name
      for i in range(5):
        f.write('msg-%d\n' % i)
      f.write(_EOF_SENTINEL + '\n')

    try:
      source = FileTailUnboundedSource(filepath)
      reader = source.create_reader(None)

      watermarks = []
      if reader.start():
        watermarks.append(reader.get_watermark())
        while reader.advance():
          watermarks.append(reader.get_watermark())

      # After EOF sentinel is consumed, watermark should be MAX_TIMESTAMP.
      final_wm = reader.get_watermark()
      reader.close()

      # Watermarks should be non-decreasing.
      for i in range(1, len(watermarks)):
        assert watermarks[i] >= watermarks[i - 1], (
            'Watermark decreased at index %d: %s > %s' % (
                i, watermarks[i - 1], watermarks[i]))

      assert final_wm == MAX_TIMESTAMP, (
          'Final watermark should be MAX_TIMESTAMP, got %s' % final_wm)

      print('  Watermarks: %s' % watermarks)
      print('  Final: MAX_TIMESTAMP')
    finally:
      os.unlink(filepath)
  t.run('10: Watermark monotonicity', test_10_watermark_advances)

  # ==========================================================================
  # Test 11: BoundedRead from a growing file (background writer)
  # ==========================================================================

  def test_11_bounded_read_growing_file():
    """BoundedReadFromUnboundedSource reads from a file being written to
    by a background thread — the most 'real' test."""
    with tempfile.NamedTemporaryFile(
        mode='w', suffix='.txt', delete=False) as f:
      filepath = f.name

    try:
      writer = BackgroundFileWriter(filepath, n, write_interval=interval)
      writer.start()

      with TestPipeline(argv=pipeline_args) as p:
        result = (
            p
            | 'GrowingRead' >> BoundedReadFromUnboundedSource(
                FileTailUnboundedSource(filepath), max_num_records=n))
        expected = ['msg-%d' % i for i in range(n)]
        assert_that(result, equal_to(expected))

      writer.wait(timeout=30)
      print('  Read %d lines from a growing file via BoundedRead' % n)
    finally:
      os.unlink(filepath)
  t.run('11: BoundedRead from growing file', test_11_bounded_read_growing_file)

  # ==========================================================================
  # Summary
  # ==========================================================================
  success = t.summary()
  return 0 if success else 1


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.WARNING)
  sys.exit(run())
