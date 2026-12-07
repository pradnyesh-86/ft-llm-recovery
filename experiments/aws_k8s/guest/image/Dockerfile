# Parent can supply a digest-pinned Linux/amd64 Python 3.12 slim base.
ARG BASE=python:3.12-slim
FROM ${BASE}
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 \
    TOKENIZERS_PARALLELISM=false OMP_NUM_THREADS=2 MKL_NUM_THREADS=2 OPENBLAS_NUM_THREADS=1
RUN python -m pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu 'torch==2.6.0+cpu' && \
    python -m pip install --no-cache-dir 'transformers==4.51.3' 'safetensors==0.8.0' && \
    python -c "import sys, torch, transformers, safetensors; from transformers import AutoModelForCausalLM, AutoTokenizer, DynamicCache; from safetensors.torch import load_file, save_file; assert sys.version_info[:2] == (3,12) and torch.__version__ == '2.6.0+cpu' and transformers.__version__ == '4.51.3' and safetensors.__version__ == '0.8.0'"
WORKDIR /app
COPY service.py /app/service.py
EXPOSE 8000
ENTRYPOINT ["python","-B","/app/service.py"]
