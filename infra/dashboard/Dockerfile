# One image for the dashboard and the API; the repo is mounted at /workspace at run time.
FROM python:3.12-slim
WORKDIR /workspace
COPY dashboard/requirements.txt /tmp/dashboard.txt
COPY api/requirements.txt /tmp/api.txt
RUN pip install --no-cache-dir -r /tmp/dashboard.txt -r /tmp/api.txt
# docker CLI only (no daemon): the API's Demo controls run fixed commands in fraud-spark through the host socket
ADD https://download.docker.com/linux/static/stable/x86_64/docker-27.3.1.tgz /tmp/docker.tgz
RUN tar -xzf /tmp/docker.tgz -C /usr/local/bin --strip-components=1 docker/docker && rm /tmp/docker.tgz
EXPOSE 8502 8000
CMD ["streamlit", "run", "dashboard/app.py", "--server.port", "8502", "--server.address", "0.0.0.0", "--server.headless", "true", "--browser.gatherUsageStats", "false"]
