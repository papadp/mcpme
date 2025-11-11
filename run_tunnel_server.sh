watchmedo auto-restart --directory=./src/ --pattern "*.py" --recursive --signal SIGTERM \
    python3 /app/src/tunnel_server/tunnel_server_main.py
