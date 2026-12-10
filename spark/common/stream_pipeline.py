"""stream_pipeline: moves what is new in ODS through STG and the DWH. Called by the streaming job after every micro-batch.

The two watermarks (ops.watermark, pipeline 'jobs') say how far each step has got:
    ods_to_stg   the largest ODS run_id that is in STG
    stg_to_dwh   the largest ODS run_id that is in the DWH
A step that failed leaves its watermark where it was, so the next call does only what is still missing. Every step can
be repeated safely (anti joins, replaces), so a repeat never adds a row twice.
"""
import time


class PipelineError(RuntimeError):
    pass


def run_once(spark, io, steps, say=print):
    """io: get_watermark(layer), set_watermark(layer, run_id), max_run_id(), stg_problems(upper), dwh_problems().
    steps: the functions of incremental_steps. Returns {step: seconds}, or None when nothing was waiting."""
    timings = {}

    def step(name, function, *args):
        started = time.time()
        function(*args)
        timings[name] = round(time.time() - started, 1)

    stg_mark = io.get_watermark("ods_to_stg") or ""
    upper = io.max_run_id() or ""          # freeze the bound: rows that arrive during the run wait for the next call
    if upper > stg_mark:
        step("jobs_to_stg", steps.jobs_to_stg, spark, upper)
        step("dims_to_stg", steps.job_dims_to_stg, spark)
        step("helpers_to_stg", steps.job_helpers_to_stg, spark)
        problems = io.stg_problems(upper)
        if problems:
            raise PipelineError("Rows were lost between ODS and STG: " + " | ".join(problems))
        io.set_watermark("ods_to_stg", upper)
        stg_mark = upper

    if (io.get_watermark("stg_to_dwh") or "") < stg_mark:
        step("dims_to_dwh", steps.job_dims_to_dwh, spark)
        step("facts_to_dwh", steps.job_facts_to_dwh, spark)
        step("skill_gap", steps.skill_gap_to_dwh, spark)
        problems = io.dwh_problems()
        if problems:
            raise PipelineError("DWH row counts do not match: " + " | ".join(problems))
        io.set_watermark("stg_to_dwh", stg_mark)
    return timings or None


def run_with_retries(spark, io, steps, retries=3, wait=10, sleep=time.sleep, say=print):
    """run_once, tried up to `retries` times. After the last failure the error is raised (the streaming job then stops)."""
    for attempt in range(1, retries + 1):
        try:
            return run_once(spark, io, steps, say)
        except Exception as error:   # noqa
            say(f"STREAM pipeline: attempt {attempt} of {retries} failed: {type(error).__name__}: {error}")
            if attempt == retries:
                raise
            sleep(wait)
