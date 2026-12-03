"""Live dashboard (bonus feature): a read-only web view over the pipeline's PostgreSQL tables.

    python -m live.server            # http://127.0.0.1:8050

The batch pipeline (Airflow / ``python pipeline.py``) stays the only writer of the
database. This package only SELECTs from the tables and views it maintains and pushes
a browser update the moment a run starts, finishes or loads new bars.
"""
