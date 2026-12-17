import base64
import io
import os
import time
import traceback

import torch
from PIL import Image
from torchvision import models, transforms

DEFAULT_THREADS = int(os.environ.get("TORCH_NUM_THREADS", "4"))
DEFAULT_INTEROP_THREADS = int(os.environ.get("TORCH_NUM_INTEROP_THREADS", "1"))
DEFAULT_MODEL_NAME = os.environ.get("MODEL_NAME", "resnet18")
DEFAULT_IMAGE_PATH = os.environ.get("DEFAULT_IMAGE_PATH", "/app/default_image.jpg")

torch.set_num_threads(DEFAULT_THREADS)
torch.set_num_interop_threads(DEFAULT_INTEROP_THREADS)

# Keep loaded models in memory across warm invocations
LOADED_MODELS = {}

# Load ImageNet labels once
with open("/app/imagenet_classes.txt", "r") as f:
    LABELS = [s.strip() for s in f.readlines()]

# Read default JPEG bytes once (still JPEG-decoded per invocation to match real workload)
DEFAULT_IMAGE_BYTES = None
if os.path.isfile(DEFAULT_IMAGE_PATH):
    with open(DEFAULT_IMAGE_PATH, "rb") as f:
        DEFAULT_IMAGE_BYTES = f.read()

PREPROCESS = transforms.Compose([
    transforms.Resize(256),
    transforms.CenterCrop(224),
    transforms.ToTensor(),
    transforms.Normalize(
        mean=[0.485, 0.456, 0.406],
        std=[0.229, 0.224, 0.225],
    ),
])

MODEL_WEIGHTS = {
    "mobilenet_v3_small": models.MobileNet_V3_Small_Weights.IMAGENET1K_V1,
    "resnet18": models.ResNet18_Weights.IMAGENET1K_V1,
}


def pre_process(image):
    input_image = image.convert("RGB")
    input_tensor = PREPROCESS(input_image)
    return input_tensor.unsqueeze(0)


def predict(input_tensor, model):
    with torch.no_grad():
        output = model(input_tensor)

    prob = torch.nn.functional.softmax(output[0], dim=0)
    high_prob, pred_label = torch.topk(prob, 1)

    predicted_class = LABELS[pred_label[0]]
    probability = high_prob[0].item()
    return str(predicted_class), probability


def load_model(model_name):
    if not hasattr(models, model_name):
        raise ValueError(f"Unsupported torchvision model: {model_name}")
    weights = MODEL_WEIGHTS.get(model_name, "DEFAULT")
    model_fn = getattr(models, model_name)
    model = model_fn(weights=weights)
    model.to("cpu")
    model.eval()
    return model


def get_model(model_name):
    if model_name not in LOADED_MODELS:
        LOADED_MODELS[model_name] = load_model(model_name)
        return LOADED_MODELS[model_name], True
    return LOADED_MODELS[model_name], False


def main(args):
    try:
        args = args or {}
        model_name = args.get("model_name", DEFAULT_MODEL_NAME)
        num_threads = args.get("num_threads", None)
        if num_threads is not None:
            n = int(num_threads)
            if n > 0 and torch.get_num_threads() != n:
                torch.set_num_threads(n)

        image_b64 = args.get("image_data", None)
        if image_b64 is not None:
            image_bytes = base64.b64decode(image_b64)
        elif DEFAULT_IMAGE_BYTES is not None:
            image_bytes = DEFAULT_IMAGE_BYTES
        else:
            return {"body": {"Failed": "No input image!"}}

        start_wall = time.time()
        start = time.perf_counter()

        image = Image.open(io.BytesIO(image_bytes))
        preprocessed_input = pre_process(image)
        preprocess_time = time.perf_counter()

        model, was_cold = get_model(model_name)
        model_access_time = time.perf_counter()

        prediction, probability = predict(preprocessed_input, model)
        prediction_time = time.perf_counter()
        end_wall = time.time()
        total_s = prediction_time - start

        return {
            "body": {
                "cold": was_cold,
                "start": start_wall,
                "end": end_wall,
                "latency": total_s,
                "model_name": model_name,
                "prediction_class": prediction,
                "probability": probability,
                "torch_threads": torch.get_num_threads(),
                "torch_interop_threads": torch.get_num_interop_threads(),
                "preprocess_s": preprocess_time - start,
                "model_access_s": model_access_time - preprocess_time,
                "inference_s": prediction_time - model_access_time,
            }
        }
    except Exception as e:
        return {
            "error": str(e),
            "traceback": traceback.format_exc(),
            "body": "Model crashed",
        }, 500
