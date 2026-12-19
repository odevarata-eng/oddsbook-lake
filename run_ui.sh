#!/usr/bin/env bash
cd "$(dirname "$0")" || exit 1
exec uv run streamlit run app.py
