FROM python:3.13-alpine

RUN pip install uv

RUN mkdir /data
WORKDIR /data

RUN apk add --no-cache nodejs npm git openssh-client curl

RUN uv venv
RUN uv pip install fastmcp

COPY requirements.txt /data

RUN pip install -r requirements.txt

WORKDIR /app
