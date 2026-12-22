FROM python:3.12-slim-bookworm
ENV TZ=Asia/Shanghai PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 \
    LITELLM_LOCAL_MODEL_COST_MAP=True PIP_DISABLE_PIP_VERSION_CHECK=1
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl tzdata \
    && rm -rf /var/lib/apt/lists/* && useradd --create-home --uid 10001 radar
WORKDIR /app
COPY requirements.txt ./
RUN python -m pip install --no-cache-dir --require-hashes -r requirements.txt && python -m pip check
COPY config ./config
COPY trendradar ./trendradar
COPY mcp_server ./mcp_server
COPY LICENSE markets.py runner.py ./
RUN mkdir /app/output && chown radar:radar /app/output
USER radar
RUN python -c "import runner; m=runner.m; m.endpoints(); assert sum(m.WEIGHTS.values())==100 and m.make_ai('build-test',1).system_prompt"
ENTRYPOINT ["python", "runner.py"]
CMD ["scheduled"]
