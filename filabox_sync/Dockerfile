ARG BUILD_FROM
FROM $BUILD_FROM
RUN apk add --no-cache python3 py3-aiohttp
COPY run.py /run.py
ENTRYPOINT []
CMD ["python3", "-u", "/run.py"]
