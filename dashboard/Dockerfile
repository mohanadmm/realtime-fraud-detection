FROM python:3.11-slim
RUN pip install --no-cache-dir streamlit==1.40.2 pymongo==4.10.1 pandas==2.2.3 plotly==5.24.1
WORKDIR /app
COPY app.py .
EXPOSE 8501
CMD ["streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0", "--server.headless=true", "--browser.gatherUsageStats=false"]
