import subprocess
import sys


def run_script(script_name):
    return subprocess.Popen([sys.executable, script_name])


if __name__ == "__main__":
    consumer_scripts = [
        "biometric_consumer.py",
        "environment_consumer.py",
        "sleep_stats_consumer.py"
    ]

    processes = []

    # launch all consumer scripts asynchronously
    for script in consumer_scripts:
        proc = run_script(script)
        processes.append(proc)

    for proc in processes:
        proc.wait()
