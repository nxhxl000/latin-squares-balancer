"""SSH-утилиты для подключения к ВМ."""

import os

import paramiko


def get_ssh_client(host, user, key_path, port=22, timeout=15):
    key_path = os.path.expanduser(key_path)

    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    pkey = None
    for key_class in (paramiko.RSAKey, paramiko.Ed25519Key, paramiko.ECDSAKey):
        try:
            pkey = key_class.from_private_key_file(key_path)
            break
        except Exception:
            continue

    if pkey is not None:
        client.connect(hostname=host, username=user, pkey=pkey,
                       port=port, timeout=timeout)
    else:
        client.connect(hostname=host, username=user, key_filename=key_path,
                       port=port, timeout=timeout)

    return client
