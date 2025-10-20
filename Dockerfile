FROM mirror.gcr.io/library/python:3.11-slim

RUN pip install kafka-python snowflake-connector-python python-dotenv pandas snowflake-connector-python[pandas] streamlit

WORKDIR /app
COPY . /app

CMD ["bash"]