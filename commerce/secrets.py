import os


def secret(name: str) -> str:
    if os.getenv(name):
        return os.environ[name]
    from google.cloud import secretmanager
    resource = os.environ[name + "_SECRET"]
    return secretmanager.SecretManagerServiceClient().access_secret_version(
        request={"name": resource}
    ).payload.data.decode()
