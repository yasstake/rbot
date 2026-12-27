from .rbot import *
import signal
import sys

if hasattr(rbot, "__all__"): # type: ignore
    __all__ = rbot.__all__ # type: ignore


def terminate(_a, _b):
    print("terminate", _a, _b)
    exit(0)
    
signal.signal(signal.SIGINT, terminate)



from .study import Study  # noqa: E402


def mount_google_drive(rbot_path = 'RUSTY-BOT'):
    import sys
    if 'google.colab' in sys.modules:
        from google.colab import drive
        target = '/content/drive/'
        drive.mount(target)
        drive_path = target + 'MyDrive' + '/' +  rbot_path
        rbot.set_db_root(drive_path)
        print('rbot db path is  [' + drive_path  + ']')
    else:
        print('NOT running on Google Colab')


print("rbot version: ", rbot.__version__, file=sys.stderr)
print("!!! ABSOLUTELY NO WARRANTY. USE AT YOUR OWN RISK !!!", file=sys.stderr)
print("For some exchange, an affliate or referer link may be included.", file=sys.stderr)
print("Distributed under LGPL license. https://www.gnu.org/licenses/lgpl-3.0.txt", file=sys.stderr)
print("See the document at https://github.com/yasstake/rbot", file=sys.stderr)
print("All rights reserved. (c) 2022-2026 rbot(rusty-bot) developers / yasstake", file=sys.stderr)

