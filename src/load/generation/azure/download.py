import urllib.request as url
import argparse
import os
import tarfile


def download(target_folder):
    filename = "azurefunctions-dataset2019.tar.xz"
    # Official Microsoft GitHub Release (the legacy Azure Blob URL now returns HTTP 409)
    tar_url = (
        "https://github.com/Azure/AzurePublicDataset/releases/download/"
        "dataset-functions-2019/azurefunctions_dataset2019_azurefunctions-dataset2019.tar.xz"
    )

    target_file = os.path.join(target_folder, filename)
    os.makedirs(target_folder, exist_ok=True)
    print("downloading {} to {}".format(tar_url, target_file))

    with open(target_file, "w+b") as f:
        with url.urlopen(tar_url) as resp:
            while True:
                chunk = resp.read(1024 * 1024)
                if not chunk:
                    break
                f.write(chunk)

    print("unzipping tar to ", target_folder)
    with tarfile.open(target_file, "r:xz") as tar_f:
        tar_f.extractall(target_folder)

    os.remove(target_file)


if __name__ == "__main__":
    argparser = argparse.ArgumentParser()
    argparser.add_argument("--out-folder", "-o", required=True)
    args = argparser.parse_args()
    download(args.out_folder)
