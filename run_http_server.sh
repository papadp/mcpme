#ash /data/systems/communite_server/utils/wait_for_db.sh

watchmedo auto-restart --directory=./src/ --pattern "*.py" --ignore-patterns="utils/*.py" --recursive --signal SIGTERM \
    python3 /app/src/http_server/server_main.py
