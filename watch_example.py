import apache_beam as beam
import apache_beam.transforms.watch as watch
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.utils.timestamp import Timestamp
from datetime import datetime, timezone


class TimePollFn:

    def __call__(self, element, timestamp):

        now = Timestamp.now()

        return watch.PollResult.incomplete(
            timestamp=now,
            outputs=[f"Current time: {datetime.now(timezone.utc).isoformat()}"]
        )


def run():

    options = PipelineOptions(
        streaming=True,
        # save_main_session=True # probably not needed for such a simple example
    )

    # interval: check for new files every 5 seconds
    # duration: stop after 15 seconds
    # For other runners, we can try other suggestions mentioned in
    # https://github.com/apache/beam/blob/master/sdks/python/apache_beam/examples/watch_fileio_example.py
    duration = 10

    with beam.Pipeline(options=options) as p:

        (
            p
            | beam.Create(["polling"])
            | watch.Watch(TimePollFn())
                  .with_poll_interval(5.0)
                  .with_termination_per_input(watch.AfterIterations(duration))
            | beam.Map(print)
        )
    print("Pipeline exited")

if __name__ == "__main__":
    run()