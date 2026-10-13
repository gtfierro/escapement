"""Run the live generator -> metadata-selected DAG -> terminal consumer example.

    uv run --locked python examples/acquirium_bridge.py

See examples/live/README.md and the separate generator.py, dag.py and consumer.py.
"""
from live.run import main


if __name__ == "__main__":
    main()
