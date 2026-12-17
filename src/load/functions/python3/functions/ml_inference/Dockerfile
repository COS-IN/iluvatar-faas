FROM docker.io/plalelab/ckn_faas_mobilenet_v3_small-iluvatar-action-http:latest

ENV TORCH_NUM_THREADS=4
ENV TORCH_NUM_INTEROP_THREADS=1
ENV MODEL_NAME=resnet18
ENV DEFAULT_IMAGE_PATH=/app/default_image.jpg

# Pre-bake torchvision model weights into /root/.cache/torch/hub/checkpoints/
# and create a deterministic sample JPEG so cold starts make zero network calls.
RUN python3 -c '\
from torchvision import models; \
from PIL import Image; \
models.mobilenet_v3_small(weights=models.MobileNet_V3_Small_Weights.IMAGENET1K_V1); \
models.resnet18(weights=models.ResNet18_Weights.IMAGENET1K_V1); \
img = Image.new("RGB", (640, 480), color=(73, 109, 137)); \
img.save("/app/default_image.jpg", format="JPEG", quality=90); \
'

COPY main.py /app/main.py
COPY gunicorn.conf.py /app/gunicorn.conf.py
