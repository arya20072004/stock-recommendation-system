"""
Accounts for the site. There is no sign-up page: whoever runs this PC creates them.

    python scripts/users.py add USERNAME --name "Full Name"   # asks for a password (typed, never shown)
    python scripts/users.py password USERNAME                 # set a new password and sign the account out everywhere
    python scripts/users.py disable USERNAME                  # block the account; its data is kept
    python scripts/users.py enable USERNAME
    python scripts/users.py list

Positions saved before accounts existed go to the first account created.
"""

import argparse
import getpass
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.accounts.store import AccountError, AccountStore, check_new_password  # noqa: E402
from src.positions.store import PositionStore  # noqa: E402


def ask_password() -> str:
    password = check_new_password(getpass.getpass("Password (at least 10 characters, not shown): "))
    if getpass.getpass("Again: ") != password:
        raise AccountError("The two passwords are different.")
    return password


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list")
    for cmd in ("add", "password", "disable", "enable"):
        p = sub.add_parser(cmd)
        p.add_argument("username")
        if cmd == "add":
            p.add_argument("--name", default="")
    args = parser.parse_args(argv)
    store = AccountStore()
    try:
        if args.cmd == "list":
            for u in store.users():
                print(f"{u['username']:<20} {u['name']:<30} {'active' if u['active'] else 'disabled'}")
            return 0
        if args.cmd == "add":
            if store.find(args.username):
                raise AccountError(f"The account {args.username} already exists.")
            first = not store.users()
            user = store.add_user(args.username, args.name, ask_password())
            moved = PositionStore().claim_unowned(user["id"]) if first else 0
            print(f"Created {user['username']}." + (f" {moved} existing position(s) now belong to it." if moved else ""))
            return 0
        user = store.find(args.username)
        if not user:
            raise AccountError(f"No account called {args.username}.")
        if args.cmd == "password":
            store.set_password(user["id"], ask_password())
            print(f"Password changed. {user['username']} has been signed out everywhere.")
        else:
            store.set_active(user["id"], args.cmd == "enable")
            print(f"{user['username']} is {args.cmd}d.")
    except AccountError as ex:
        print(ex, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
