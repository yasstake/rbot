"""Print MCP client registration for this installation. Never edits client settings."""
import json
import os
import shlex
import shutil
import subprocess
import sys

CLIENTS = ("claude-code", "claude-desktop", "chatgpt", "codex")


def _server():
    """Absolute launch command. Symlinks are kept so venv and pipx paths stay valid."""
    here = os.path.dirname(os.path.abspath(sys.executable))
    for path in (os.path.abspath(sys.argv[0]), os.path.join(here, "rbot-ai")):
        if os.path.basename(path).lower() in ("rbot-ai", "rbot-ai.exe"):
            found = shutil.which(path)
            if found:
                return [found, "serve"]
    return [os.path.abspath(sys.executable), "-m", "rbot.ai", "serve"]


def _env():
    # GUI clients do not inherit the shell, so carry a custom data location over.
    root = os.getenv("RBOT_DB_ROOT")
    return {"RBOT_DB_ROOT": os.path.abspath(root)} if root else {}


def _shell(args):
    return subprocess.list2cmdline(args) if sys.platform == "win32" else shlex.join(args)


def _toml(value):
    return json.dumps(value, ensure_ascii=False)


def render(client):
    server, env = _server(), _env()
    flags = [part for key, value in env.items() for part in ("--env", key + "=" + value)]
    if client == "claude-code":
        return _shell(["claude", "mcp", "add", "--scope", "user", "rbot", *flags, "--", *server])
    if client == "codex":
        return _shell(["codex", "mcp", "add", "rbot", *flags, "--", *server])
    if client == "claude-desktop":
        entry = dict(command=server[0], args=server[1:], **({"env": env} if env else {}))
        return json.dumps({"mcpServers": {"rbot": entry}}, indent=2, ensure_ascii=False)
    if client == "chatgpt":
        lines = ["[mcp_servers.rbot]", "command = " + _toml(server[0]), "args = " + _toml(server[1:])]
        if env:
            lines += ["", "[mcp_servers.rbot.env]"]
            lines += [key + " = " + _toml(value) for key, value in env.items()]
        return "\n".join(lines)
    raise ValueError("choose a client: " + ", ".join(CLIENTS))


def render_all():
    titles = {
        "claude-code": "Claude Code: run in a terminal",
        "claude-desktop": "Claude Desktop: merge into claude_desktop_config.json, then restart",
        "chatgpt": "ChatGPT desktop app: add to ~/.codex/config.toml, then restart",
        "codex": "Codex CLI: run in a terminal (shares settings with the ChatGPT desktop app)",
    }
    return "\n\n".join("# %s\n%s" % (titles[name], render(name)) for name in CLIENTS)
