import json
from app.cities import CITIES  # adjust import name to match your cities.py
from app.pipeline import run_pipeline

def main() -> None:
    result = run_pipeline(CITIES)
    print(json.dumps(result))

if __name__ == "__main__":
    main()
