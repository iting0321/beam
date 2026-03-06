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

"""PTransforms for watching growing datasets.

The Watch transform is used to watch for new outputs from a polling function
over time. It allows for continuous monitoring of growing datasets by repeatedly
calling a user-defined polling function.

Example usage::

  import apache_beam as beam
  from apache_beam.transforms import watch
  from apache_beam.utils.timestamp import Timestamp
  import time

  def poll_fn(element, timestamp):
    '''Poll function that returns new outputs for the given input.'''
    # List files or check for new data
    outputs = []
    # ... implementation to detect new outputs ...
    
    # Return complete or incomplete result
    if all_files_found:
      return watch.PollResult.complete(timestamp, outputs)
    else:
      return watch.PollResult.incomplete(timestamp, outputs)

  with beam.Pipeline() as p:
    (p
     | beam.Create(['input1', 'input2'])
     | watch.Watch(poll_fn)
         .with_poll_interval(5.0)  # Poll every 5 seconds
         .with_termination_per_input(
             watch.AfterTotalOf(duration=60.0))  # Stop after 60 seconds
     | beam.Map(lambda kv: f'{kv[0]}: {kv[1]}'))
"""

import hashlib
import logging
import time
from typing import Any
from typing import Callable
from typing import Dict
from typing import Generic
from typing import Iterable
from typing import List
from typing import Optional
from typing import Set
from typing import Tuple
from typing import TypeVar

import apache_beam as beam
from apache_beam import coders
from apache_beam.transforms import core
from apache_beam.transforms.core import DoFn
from apache_beam.transforms.core import RestrictionProvider
from apache_beam.transforms.ptransform import PTransform
from apache_beam.transforms.window import TimestampedValue
from apache_beam.utils.timestamp import Duration
from apache_beam.utils.timestamp import MAX_TIMESTAMP
from apache_beam.utils.timestamp import Timestamp

_LOGGER = logging.getLogger(__name__)

InputT = TypeVar('InputT')
OutputT = TypeVar('OutputT')
KeyT = TypeVar('KeyT')
StateT = TypeVar('StateT')


class PollResult(Generic[OutputT]):
  """The result of a single invocation of a poll function.
  
  A PollResult contains a list of timestamped outputs and indicates whether
  polling for the current input should continue or is complete.
  """

  def __init__(
      self,
      outputs: List[TimestampedValue],
      watermark: Optional[Timestamp] = None):
    """Initialize a PollResult.
    
    Args:
      outputs: List of TimestampedValue objects containing the outputs.
      watermark: Optional watermark for future outputs. If None, it will be
        inferred. If set to MAX_TIMESTAMP, indicates that polling is complete.
    """
    self._outputs = outputs
    self._watermark = watermark

  @property
  def outputs(self) -> List[TimestampedValue]:
    """Returns the list of outputs from this poll."""
    return self._outputs

  @property
  def watermark(self) -> Optional[Timestamp]:
    """Returns the watermark for future outputs, or None if not set."""
    return self._watermark

  @staticmethod
  def complete(
      timestamp: Timestamp,
      outputs: List[OutputT]) -> 'PollResult[OutputT]':
    """Creates a PollResult indicating that polling is complete.
    
    Matches Java's PollResult.complete(Instant, List) method.
    
    Args:
      timestamp: The timestamp to assign to all outputs.
      outputs: List of output values.
      
    Returns:
      A PollResult with the given outputs and a watermark indicating completion.
    """
    timestamped_outputs = [
        TimestampedValue(output, timestamp) for output in outputs
    ]
    return PollResult(timestamped_outputs, MAX_TIMESTAMP)

  @staticmethod
  def incomplete(
      timestamp: Timestamp,
      outputs: List[OutputT]) -> 'PollResult[OutputT]':
    """Creates a PollResult indicating that more outputs may appear.
    
    Matches Java's PollResult.incomplete(Instant, List) method.
    
    Args:
      timestamp: The timestamp to assign to all outputs.
      outputs: List of output values.
      
    Returns:
      A PollResult with the given outputs and no watermark.
    """
    timestamped_outputs = [
        TimestampedValue(output, timestamp) for output in outputs
    ]
    return PollResult(timestamped_outputs, None)
  
  def withOutputs(self, outputs: List[TimestampedValue]) -> 'PollResult[OutputT]':
    """Returns a new PollResult with the specified outputs.
    
    Matches Java's withOutputs() method.
    
    Args:
      outputs: New list of timestamped outputs.
      
    Returns:
      A new PollResult with the same watermark but new outputs.
    """
    return PollResult(outputs, self._watermark)

  def with_watermark(self, watermark: Timestamp) -> 'PollResult[OutputT]':
    """Returns a new PollResult with the specified watermark.
    
    Args:
      watermark: The watermark representing the lower bound on timestamps
        of future outputs.
        
    Returns:
      A new PollResult with the same outputs but the specified watermark.
    """
    return PollResult(self._outputs, watermark)

  def __repr__(self):
    return f'PollResult(outputs={len(self._outputs)}, watermark={self._watermark})'


class TerminationCondition(Generic[InputT, StateT]):
  """Strategy for determining when to stop polling an input.
  
  A TerminationCondition maintains state for each input and determines when
  to stop polling based on various criteria (time elapsed, iterations, etc.).
  """

  def get_state_coder(self) -> coders.Coder:
    """Returns the coder for the state of this condition."""
    raise NotImplementedError

  def for_new_input(
      self, now: Timestamp, input_value: Optional[InputT]) -> StateT:
    """Creates initial state for a newly arrived input.
    
    Args:
      now: Current timestamp.
      input_value: The input value.
      
    Returns:
      Initial state for this input.
    """
    raise NotImplementedError

  def on_seen_new_output(self, now: Timestamp, state: StateT) -> StateT:
    """Updates state when a new output is seen.
    
    Args:
      now: Current timestamp.
      state: Current state.
      
    Returns:
      Updated state.
    """
    return state

  def on_poll_complete(self, state: StateT) -> StateT:
    """Updates state after a poll completes.
    
    Args:
      state: Current state.
      
    Returns:
      Updated state.
    """
    return state

  def can_stop_polling(self, now: Timestamp, state: StateT) -> bool:
    """Determines if polling should stop for the current input.
    
    Args:
      now: Current timestamp.
      state: Current state.
      
    Returns:
      True if polling should stop, False otherwise.
    """
    raise NotImplementedError

  def state_to_string(self, state: StateT) -> str:
    """Returns a human-readable representation of the state.
    
    Args:
      state: The state to describe.
      
    Returns:
      String representation of the state.
    """
    return str(state)


class Never(TerminationCondition[InputT, int]):
  """Termination condition that never terminates.
  
  Polling continues until the poll function returns a complete result.
  """

  def get_state_coder(self) -> coders.Coder:
    return coders.VarIntCoder()

  def for_new_input(self, now: Timestamp, input_value: Optional[InputT]) -> int:
    return 0

  def can_stop_polling(self, now: Timestamp, state: int) -> bool:
    return False

  def state_to_string(self, state: int) -> str:
    return 'Never'


class AfterTotalOf(TerminationCondition[InputT, Tuple[Timestamp, float]]):
  """Termination condition based on total time elapsed since input arrival.
  
  Args:
    duration: Maximum time in seconds to poll after input arrival.
  """

  def __init__(self, duration: float):
    """Initialize AfterTotalOf condition.
    
    Args:
      duration: Duration in seconds.
    """
    self._duration = duration

  def get_state_coder(self) -> coders.Coder:
    return coders.TupleCoder([coders.coders.TimestampCoder(), coders.FloatCoder()])

  def for_new_input(
      self, now: Timestamp, input_value: Optional[InputT]
  ) -> Tuple[Timestamp, float]:
    return (now, self._duration)

  def can_stop_polling(
      self, now: Timestamp, state: Tuple[Timestamp, float]) -> bool:
    start_time, max_duration = state
    elapsed = (now.micros - start_time.micros) / 1_000_000.0
    return elapsed > max_duration

  def state_to_string(self, state: Tuple[Timestamp, float]) -> str:
    start_time, max_duration = state
    return f'AfterTotalOf(started={start_time}, max_duration={max_duration}s)'


class AfterTimeSinceNewOutput(
    TerminationCondition[InputT, Tuple[Timestamp, float]]):
  """Termination condition based on time since last new output.
  
  Args:
    duration: Maximum time in seconds without new output before terminating.
  """

  def __init__(self, duration: float):
    """Initialize AfterTimeSinceNewOutput condition.
    
    Args:
      duration: Duration in seconds.
    """
    self._duration = duration

  def get_state_coder(self) -> coders.Coder:
    return coders.TupleCoder([coders.coders.TimestampCoder(), coders.FloatCoder()])

  def for_new_input(
      self, now: Timestamp, input_value: Optional[InputT]
  ) -> Tuple[Timestamp, float]:
    return (now, self._duration)

  def on_seen_new_output(
      self, now: Timestamp, state: Tuple[Timestamp, float]
  ) -> Tuple[Timestamp, float]:
    _, duration = state
    return (now, duration)

  def can_stop_polling(
      self, now: Timestamp, state: Tuple[Timestamp, float]) -> bool:
    last_new_output_time, max_duration = state
    elapsed = (now.micros - last_new_output_time.micros) / 1_000_000.0
    return elapsed > max_duration

  def state_to_string(self, state: Tuple[Timestamp, float]) -> str:
    last_output_time, max_duration = state
    return (
        f'AfterTimeSinceNewOutput(last_output={last_output_time}, '
        f'max_duration={max_duration}s)')


class AfterIterations(TerminationCondition[InputT, int]):
  """Termination condition based on number of polling iterations.
  
  Useful for deterministic testing.
  
  Args:
    iterations: Maximum number of polling iterations per input.
  """

  def __init__(self, iterations: int):
    """Initialize AfterIterations condition.
    
    Args:
      iterations: Maximum number of iterations.
    """
    self._max_iterations = iterations

  def get_state_coder(self) -> coders.Coder:
    return coders.VarIntCoder()

  def for_new_input(self, now: Timestamp, input_value: Optional[InputT]) -> int:
    return 0

  def on_poll_complete(self, state: int) -> int:
    return state + 1

  def can_stop_polling(self, now: Timestamp, state: int) -> bool:
    return state >= self._max_iterations

  def state_to_string(self, state: int) -> str:
    return f'AfterIterations(iterations={state}, max={self._max_iterations})'


class Watch(PTransform):
  """Transform for watching growing datasets.
  
  The Watch transform continuously polls for new outputs from a poll function
  for each input element. The poll function is called periodically until either:
  1. The poll function returns a complete result, or
  2. A termination condition is met.
  
  Example::
  
    def my_poll_fn(element, timestamp):
      # Check for new files, data, etc.
      new_items = check_for_new_items(element)
      if no_more_expected:
        return watch.PollResult.complete(Timestamp.now(), new_items)
      else:
        return watch.PollResult.incomplete(Timestamp.now(), new_items)
    
    result = (
        pcoll
        | watch.Watch(my_poll_fn)
            .with_poll_interval(5.0)
            .with_termination_per_input(watch.AfterTotalOf(300.0)))
  """

  def __init__(
      self,
      poll_fn: Callable[[InputT, Timestamp], PollResult[OutputT]],
      poll_interval: float = 30.0,
      termination_condition: Optional[TerminationCondition] = None,
      output_key_fn: Optional[Callable[[OutputT], KeyT]] = None):
    """Initialize a Watch transform.
    
    Args:
      poll_fn: Function that takes (input, timestamp) and returns a PollResult.
      poll_interval: Time in seconds between polling attempts. Default is 30.
      termination_condition: Condition for stopping polling per input.
        Default is Never().
      output_key_fn: Optional function to extract a key from each output
        for deduplication. If None, the output itself is used as the key.
    """
    self._poll_fn = poll_fn
    self._poll_interval = poll_interval
    self._termination_condition = termination_condition or Never()
    self._output_key_fn = output_key_fn or (lambda x: x)

  def with_poll_interval(self, interval: float) -> 'Watch':
    """Returns a Watch transform with the specified poll interval.
    
    Args:
      interval: Poll interval in seconds.
      
    Returns:
      A new Watch transform with the specified interval.
    """
    return Watch(
        self._poll_fn,
        poll_interval=interval,
        termination_condition=self._termination_condition,
        output_key_fn=self._output_key_fn)

  def with_termination_per_input(
      self, condition: TerminationCondition) -> 'Watch':
    """Returns a Watch transform with the specified termination condition.
    
    Args:
      condition: The termination condition to use.
      
    Returns:
      A new Watch transform with the specified condition.
    """
    return Watch(
        self._poll_fn,
        poll_interval=self._poll_interval,
        termination_condition=condition,
        output_key_fn=self._output_key_fn)

  def with_output_key_fn(
      self, key_fn: Callable[[OutputT], KeyT]) -> 'Watch':
    """Returns a Watch transform with the specified output key function.
    
    The output key function is used for deduplication. If the same key is
    seen multiple times, only the first occurrence is emitted.
    
    Args:
      key_fn: Function to extract a key from each output.
      
    Returns:
      A new Watch transform with the specified key function.
    """
    return Watch(
        self._poll_fn,
        poll_interval=self._poll_interval,
        termination_condition=self._termination_condition,
        output_key_fn=key_fn)

  def expand(self, pcoll):
    # First stage: Watch growth and output lists of timestamped values
    # This matches Java's WatchGrowthFn behavior
    watched = pcoll | beam.ParDo(
        _WatchGrowthDoFn(
            self._poll_fn,
            self._poll_interval,
            self._termination_condition,
            self._output_key_fn))
    
    # Second stage: Split poll results into individual outputs
    # This matches Java's PollResultSplitFn behavior
    return watched | beam.ParDo(_PollResultSplitDoFn())


class _GrowthState:
  """Base class for growth restriction states.
  
  Matches Java's GrowthState hierarchy.
  """
  pass


class _PollingGrowthState(_GrowthState):
  """Represents an active polling state.
  
  Matches Java's PollingGrowthState.
  """
  def __init__(
      self,
      completed: Dict[str, Timestamp],
      poll_watermark: Optional[Timestamp],
      termination_state: Any,
      next_poll_time: Optional[float] = None):
    self.completed = completed  # Hash -> Timestamp of completed outputs
    self.poll_watermark = poll_watermark
    self.termination_state = termination_state
    # Wall-clock time (epoch seconds) at which the next poll is allowed.
    # None means "poll immediately" (first invocation).
    self.next_poll_time = next_poll_time


class _NonPollingGrowthState(_GrowthState):
  """Represents a state with pending outputs to emit.
  
  Used during checkpointing. Matches Java's NonPollingGrowthState.
  """
  def __init__(self, pending: PollResult):
    self.pending = pending


# Cache for the dynamically created tracker class (avoids circular imports)
_GrowthStateRestrictionTrackerClass = None


def _create_growth_state_tracker(restriction, output_key_fn=None):
  """Lazily creates a RestrictionTracker subclass to avoid circular imports.

  Matches Java's GrowthTracker.
  """
  global _GrowthStateRestrictionTrackerClass

  if _GrowthStateRestrictionTrackerClass is None:
    from apache_beam.io.iobase import RestrictionProgress
    from apache_beam.io.iobase import RestrictionTracker

    class _GrowthStateRestrictionTrackerImpl(RestrictionTracker):
      """RestrictionTracker for GrowthState restrictions.

      Matches Java's GrowthTracker. Key semantics:
      - Only one tryClaim() per process() invocation (shouldStop flag).
      - trySplit() has three cases depending on claim state.
      - tryClaim() validates hash-based dedup against completed set.
      """

      def __init__(self, restriction_arg, key_fn):
        self._restriction = restriction_arg
        self._output_key_fn = key_fn or (lambda x: x)
        self._should_stop = False
        self._claimed_poll_result = None
        self._claimed_termination_state = None
        self._claimed_hashes = None  # dict: hash -> timestamp

      def _hash_output(self, output_value):
        """Hash an output value via the output key function."""
        output_key = self._output_key_fn(output_value)
        return hashlib.md5(str(output_key).encode()).hexdigest()

      def current_restriction(self):
        return self._restriction

      def try_claim(self, claim):
        """Claim a poll result.  Matches Java GrowthTracker.tryClaim().

        Only one claim is allowed per process() invocation.
        For PollingGrowthState: rejects if any claimed hash is already in
          the completed set.
        For NonPollingGrowthState: rejects unless the claim exactly matches
          the pending outputs (strict replay).
        """
        if self._should_stop:
          return False

        new_outputs, termination_state = claim

        # Build hash map of newly claimed outputs
        new_claimed_hashes = {}
        for output in new_outputs.outputs:
          key_hash = self._hash_output(output.value)
          new_claimed_hashes[key_hash] = output.timestamp

        if isinstance(self._restriction, _PollingGrowthState):
          # Reject if any claimed hash overlaps with completed
          if new_claimed_hashes.keys() & self._restriction.completed.keys():
            return False
        elif isinstance(self._restriction, _NonPollingGrowthState):
          # For replay: claim must exactly match pending outputs
          expected = {
              self._hash_output(o.value)
              for o in self._restriction.pending.outputs}
          if expected != set(new_claimed_hashes.keys()):
            return False

        # Only one claim per process() invocation
        self._should_stop = True
        self._claimed_poll_result = new_outputs
        self._claimed_termination_state = termination_state
        self._claimed_hashes = new_claimed_hashes
        return True

      def try_split(self, fraction_of_remainder):
        """Split into (primary, residual).  Matches Java GrowthTracker.trySplit().

        Three cases:
        1. Nothing claimed yet: primary=EMPTY, residual=current state.
        2. NonPollingGrowthState already claimed: residual=EMPTY.
        3. PollingGrowthState with claim:
             primary = NonPollingGrowthState(claimed outputs)
             residual = PollingGrowthState(merged completed, updated termination)
        """
        if self._claimed_poll_result is None:
          # Case 1: nothing claimed — hand all work to residual
          residual = self._restriction
          self._restriction = _NonPollingGrowthState(PollResult([], None))
        elif isinstance(self._restriction, _NonPollingGrowthState):
          # Case 2: replay of prior outputs — no residual work
          residual = _NonPollingGrowthState(PollResult([], None))
        else:
          # Case 3: polling state with a successful claim
          # Residual continues polling with merged completed set
          new_completed = dict(self._restriction.completed)
          new_completed.update(self._claimed_hashes)
          claimed_wm = self._claimed_poll_result.watermark
          poll_wm = self._restriction.poll_watermark
          if claimed_wm is not None and poll_wm is not None:
            merged_wm = max(claimed_wm, poll_wm)
          else:
            merged_wm = claimed_wm or poll_wm
          residual = _PollingGrowthState(
              completed=new_completed,
              poll_watermark=merged_wm,
              termination_state=self._claimed_termination_state,
              next_poll_time=self._restriction.next_poll_time)
          # Primary replays the claimed outputs
          self._restriction = _NonPollingGrowthState(
              self._claimed_poll_result)

        self._should_stop = True
        return self._restriction, residual

      def check_done(self):
        """Matches Java GrowthTracker.checkDone()."""
        if not self._should_stop:
          raise ValueError(
              'GrowthTracker: missing tryClaim() or checkpoint call. '
              'Expected at least one.')

      def is_bounded(self):
        """Matches Java GrowthTracker.isBounded()."""
        return isinstance(self._restriction, _NonPollingGrowthState)

      def current_progress(self):
        return RestrictionProgress(fraction=0.0)

    _GrowthStateRestrictionTrackerClass = _GrowthStateRestrictionTrackerImpl

  return _GrowthStateRestrictionTrackerClass(restriction, output_key_fn)


class _WatchGrowthDoFn(DoFn):
  """DoFn that watches for growing outputs.
  
  This is an unbounded splittable DoFn that continuously polls for new outputs.
  Matches Java's WatchGrowthFn behavior.
  """

  def __init__(
      self,
      poll_fn: Callable[[InputT, Timestamp], PollResult[OutputT]],
      poll_interval: float,
      termination_condition: TerminationCondition,
      output_key_fn: Callable[[OutputT], KeyT]):
    self._poll_fn = poll_fn
    self._poll_interval = poll_interval
    self._termination_condition = termination_condition
    self._output_key_fn = output_key_fn

  def process(
      self,
      element,
      timestamp=DoFn.TimestampParam,
      restriction_tracker=DoFn.RestrictionParam(),
      watermark_estimator=DoFn.WatermarkEstimatorParam()):
    """Process an input element by polling for new outputs.
    
    This method continuously polls until termination conditions are met.
    Matches Java's WatchGrowthFn.process() behavior.
    """
    current_restriction = restriction_tracker.current_restriction()
    
    # Handle non-polling state (replaying previous outputs)
    # Matches Java: tracker.tryClaim(KV.of(priorPoll, null))
    if isinstance(current_restriction, _NonPollingGrowthState):
      pending = current_restriction.pending
      if restriction_tracker.try_claim((pending, None)):
        if pending.outputs:
          _LOGGER.info(
              '%s - re-emitting output of prior poll containing %d results.',
              element, len(pending.outputs))
          yield (element, pending.outputs)
      return  # Stop processing
    
    # Polling state
    polling_state = current_restriction

    # Time-gating: if it's not yet time to poll, just defer and let the
    # runner re-invoke us later.  This is the same pattern used by
    # ImpulseSeqGenDoFn and avoids blocking with time.sleep().
    if (polling_state.next_poll_time is not None
        and time.time() < polling_state.next_poll_time):
      restriction_tracker.defer_remainder(
          Timestamp(polling_state.next_poll_time))
      return

    now = Timestamp.now()
    
    # Call the poll function
    poll_result = self._poll_fn(element, timestamp)
    
    # Compute never-seen-before results
    new_outputs = self._compute_new_outputs(polling_state, poll_result)
    
    _LOGGER.info(
        '%s - polling returned %d results, of which %d were new.',
        element, len(poll_result.outputs), len(new_outputs.outputs))
    
    # Update termination state
    termination_state = polling_state.termination_state
    if new_outputs.outputs:
      termination_state = self._termination_condition.on_seen_new_output(
          now, termination_state)
    termination_state = self._termination_condition.on_poll_complete(
        termination_state)
    
    # Try to claim this poll result
    if not restriction_tracker.try_claim((new_outputs, termination_state)):
      _LOGGER.info('%s - will not emit poll result, tryClaim failed.', element)
      return  # Stop processing
    
    # Emit new outputs
    if new_outputs.outputs:
      yield (element, new_outputs.outputs)
    
    # Determine watermark
    computed_watermark = None
    if new_outputs.watermark is not None:
      computed_watermark = new_outputs.watermark
    elif new_outputs.outputs:
      # Use timestamp of first output (they're sorted)
      computed_watermark = new_outputs.outputs[0].timestamp
    
    # Check termination conditions
    current_time = Timestamp.now()
    if self._termination_condition.can_stop_polling(
        current_time, termination_state):
      _LOGGER.info(
          '%s - told to stop polling by termination condition at %s.',
          element, current_time)
      return  # Stop processing
    
    if computed_watermark == MAX_TIMESTAMP:
      _LOGGER.info('%s - will stop polling, reached max timestamp.', element)
      return  # Stop processing
    
    # Update watermark if available
    if computed_watermark is not None:
      watermark_estimator.set_watermark(computed_watermark)
    
    # Schedule resume for next poll interval
    _LOGGER.info(
        '%s - will resume polling in %f seconds.',
        element, self._poll_interval)
    
    # Record when the next poll is allowed (wall-clock epoch seconds).
    polling_state.next_poll_time = time.time() + self._poll_interval

    # Defer so the runner re-schedules this element.
    restriction_tracker.defer_remainder(Duration(self._poll_interval))
    return

  def _compute_new_outputs(
      self,
      state: _PollingGrowthState,
      poll_result: PollResult) -> PollResult:
    """Compute outputs that haven't been seen before.
    
    Matches Java's computeNeverSeenBeforeResults() logic.
    """
    new_pending = {}
    
    for timestamped_output in poll_result.outputs:
      output_value = timestamped_output.value
      output_key = self._output_key_fn(output_value)
      
      # Hash the output key (matching Java's hash128 approach)
      key_hash = hashlib.md5(str(output_key).encode()).hexdigest()
      
      if key_hash in state.completed or key_hash in new_pending:
        continue  # Skip duplicates
      
      new_pending[key_hash] = timestamped_output
    
    # Sort by timestamp (matching Java's behavior)
    sorted_outputs = sorted(
        new_pending.values(),
        key=lambda tv: tv.timestamp)
    
    return poll_result.with_watermark(
        poll_result.watermark).withOutputs(sorted_outputs)

  def initial_restriction(self, element):
    """Returns initial restriction for the element.
    
    Matches Java's getInitialRestriction().
    """
    return _PollingGrowthState(
        completed={},
        poll_watermark=None,
        termination_state=self._termination_condition.for_new_input(
            Timestamp.now(), element))

  def create_tracker(self, restriction):
    """Creates a restriction tracker for the given restriction.
    
    Matches Java's newTracker().
    """
    return _create_growth_state_tracker(restriction, self._output_key_fn)

  def restriction_coder(self):
    """Returns coder for the restriction.
    
    Matches Java's getRestrictionCoder().
    """
    # Simplified coder - full implementation would need proper serialization
    return coders.PickleCoder()

  def split(self, element, restriction):
    """Splits the given element and restriction.
    
    For Watch, we don't do initial splitting - each element is processed
    as a single unbounded source.
    """
    yield restriction

  def restriction_size(self, element, restriction):
    """Returns the size of a restriction.
    
    For unbounded Watch restrictions, we return a nominal size.
    """
    # For unbounded sources, return a small nominal size
    # The actual work is determined by the termination condition
    return 1.0

  def split_and_size(self, element, restriction):
    """Like split, but also does sizing, returning (restriction, size) pairs."""
    for part in self.split(element, restriction):
      yield part, self.restriction_size(element, part)

  def initial_estimator_state(self, element, restriction):
    """Returns initial state for watermark estimator.
    
    Matches Java's getInitialWatermarkEstimatorState().
    """
    return None
  
  def create_watermark_estimator(self, estimator_state):
    """Creates a watermark estimator from the given state.
    
    Matches Java's newWatermarkEstimator().
    """
    from apache_beam.io.watermark_estimators import ManualWatermarkEstimator
    return ManualWatermarkEstimator(estimator_state)

  def estimator_state_coder(self):
    """Returns coder for the watermark estimator state."""
    # The estimator state is a Timestamp or None
    return coders.PickleCoder()


class _PollResultSplitDoFn(DoFn):
  """DoFn that splits poll result lists into individual outputs.
  
  Matches Java's PollResultSplitFn behavior.
  """

  def process(
      self,
      element,
      restriction_tracker=DoFn.RestrictionParam()):
    """Split the list of outputs into individual elements.
    
    Matches Java's PollResultSplitFn.processElement().
    """
    input_key, timestamped_outputs = element
    
    restriction = restriction_tracker.current_restriction()
    position = restriction.start
    
    while restriction_tracker.try_claim(position):
      if position < len(timestamped_outputs):
        timestamped_value = timestamped_outputs[position]
        # Emit with original timestamp
        yield beam.window.TimestampedValue(
            (input_key, timestamped_value.value),
            timestamped_value.timestamp)
      position += 1

  def initial_restriction(self, element):
    """Returns initial restriction for splitting."""
    from apache_beam.io.restriction_trackers import OffsetRange
    _, timestamped_outputs = element
    return OffsetRange(0, len(timestamped_outputs))

  def create_tracker(self, restriction):
    """Creates a restriction tracker for the given restriction."""
    from apache_beam.io.restriction_trackers import OffsetRestrictionTracker
    return OffsetRestrictionTracker(restriction)

  def split(self, element, restriction):
    """Splits the given element and restriction."""
    yield restriction

  def restriction_size(self, element, restriction):
    """Returns the size of a restriction."""
    return restriction.stop - restriction.start

  def split_and_size(self, element, restriction):
    """Like split, but also does sizing, returning (restriction, size) pairs."""
    for part in self.split(element, restriction):
      yield part, self.restriction_size(element, part)

  def restriction_coder(self):
    """Returns coder for the restriction."""
    # Use PickleCoder as there's no built-in OffsetRangeCoder
    return coders.PickleCoder()


__all__ = [
    'Watch',
    'PollResult',
    'TerminationCondition',
    'Never',
    'AfterTotalOf',
    'AfterTimeSinceNewOutput',
    'AfterIterations',
]
