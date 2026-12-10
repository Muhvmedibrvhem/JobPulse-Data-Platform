"""The --mode argument of the jobs that work the same way in the initial and the incremental load."""
import argparse


def parse_mode():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["initial", "incremental"], default="initial")
    return parser.parse_args().mode