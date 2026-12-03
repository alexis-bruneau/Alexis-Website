"""Makes the admin's ADMIN_PASSWORD_HASH (docs/ACCOUNTS_SETUP.md, step 4).

    python -m app.make_password_hash

Reads the password twice with getpass (never echoed, never in the shell history) and prints only the scrypt hash, which
goes into the Container App secret admin-password-hash. The password itself is not stored anywhere by this script.
"""
import getpass
import sys

from werkzeug.security import generate_password_hash

MIN_LENGTH = 16


def make_hash(password):
    if len(password) < MIN_LENGTH:
        raise ValueError(f"Use at least {MIN_LENGTH} characters (a password manager can make one).")
    if len(password) > 128:
        raise ValueError("Use at most 128 characters.")
    return generate_password_hash(password, method="scrypt")


def main():
    first = getpass.getpass("Admin password: ")
    if getpass.getpass("Same password again: ") != first:
        sys.exit("The two passwords differ. Nothing was made.")
    try:
        print(make_hash(first))
    except ValueError as exc:
        sys.exit(str(exc))


if __name__ == "__main__":
    main()
