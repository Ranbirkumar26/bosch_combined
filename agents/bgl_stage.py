"""BGL anomaly stage: parse once (streaming, about 5 min), run the rack detector, then grade both BGL detectors.
    python agents/bgl_stage.py [--reparse]
"""
# Start other Python programs as separate processes.
import subprocess
# The Python that is running this script, and the command line.
import sys
# File paths.
from pathlib import Path

# Repository root.
ROOT = Path(__file__).resolve().parents[1]
# Let the script import the project's packages.
sys.path.insert(0, str(ROOT))
# The processed data folder and the rack detector's output folder.
DATA, OUT = ROOT / "data" / "processed", ROOT / "outputs" / "bgl_detector"

# Run only when started directly.
if __name__ == "__main__":
    # The raw BGL log file.
    raw = ROOT / "data" / "raw" / "bgl" / "BGL.log"
    # Parse it if asked to, or if the parsed table does not exist yet.
    if "--reparse" in sys.argv or not (DATA / "windows_5m_rack.parquet").exists():
        # its own process: the parser has top-level modules ("config", "common") that would shadow other agents'
        # Run the parser (agents/log_analyst/run.py) as its own process, because its modules are named "config" and "common" and would clash with other agents' modules.
        subprocess.run([sys.executable, str(ROOT / "agents" / "log_analyst" / "run.py"), "parse", "--input", str(raw),
                        # The input file and the output folder.
                        "--out", str(DATA)], check=True)
    # The rack detector (agents/anomaly_detector/run.py).
    from agents.anomaly_detector.run import run
    # Run it. If the parsed data did not change, its saved result is reused.
    r = run({"data_dir": str(DATA), "out_dir": str(OUT)})            # cached unless the parsed data changed
    # Print how many rack alerts were raised and how many load spikes were left quiet.
    print(f"{len(r['anomalies'])} rack alerts, {len(r['suppressed'])} load spikes left quiet")
    # The scorecard that grades both BGL detectors.
    score = ROOT / "outputs" / "scorecard_bgl.json"
    # Grade them again if the scorecard is missing or older than the detector output.
    if not score.exists() or score.stat().st_mtime < (OUT / "meta.json").stat().st_mtime:
        # Run evaluation/score_bgl.py.
        subprocess.run([sys.executable, str(ROOT / "evaluation" / "score_bgl.py")], check=True)
    # The "what happens before failures" analysis.
    early = ROOT / "outputs" / "precursors.json"
    # Run it again if it is missing or older than the detector output.
    if not early.exists() or early.stat().st_mtime < (OUT / "meta.json").stat().st_mtime:
        # Run analysis/precursors.py, with its output hidden.
        subprocess.run([sys.executable, str(ROOT / "analysis" / "precursors.py")], check=True, stdout=subprocess.DEVNULL)
