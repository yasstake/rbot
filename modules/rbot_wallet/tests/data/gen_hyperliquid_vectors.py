import json
from eth_account import Account
from hyperliquid.utils.signing import action_hash, sign_l1_action, order_request_to_order_wire, order_wires_to_order_action
from hyperliquid.utils.types import Cloid
KEY="0x0123456789012345678901234567890123456789012345678901234567890123"
w=Account.from_key(KEY)
cases=[]
def add(name, action, nonce, vault=None, exp=None, mainnet=True):
    h=action_hash(action, vault, nonce, exp)
    sig=sign_l1_action(w, action, vault, nonce, exp, mainnet)
    cases.append(dict(name=name, action=action, nonce=nonce, vault=vault, expires_after=exp, mainnet=mainnet, hash="0x"+h.hex(), r=sig["r"], s=sig["s"], v=sig["v"]))
o1=order_request_to_order_wire({"coin":"BTC","is_buy":True,"sz":0.001,"limit_px":95000.0,"order_type":{"limit":{"tif":"Gtc"}},"reduce_only":False,"cloid":Cloid("0x00000000000000000000000000000001")},0)
o2=order_request_to_order_wire({"coin":"ETH","is_buy":False,"sz":1.25,"limit_px":3421.5,"order_type":{"limit":{"tif":"Alo"}},"reduce_only":True},1)
o3=order_request_to_order_wire({"coin":"PURR","is_buy":True,"sz":100,"limit_px":0.12345,"order_type":{"limit":{"tif":"Ioc"}},"reduce_only":False},10000)
add("order_gtc_cloid_mainnet", order_wires_to_order_action([o1]), 1700000000000)
add("order_batch_testnet", order_wires_to_order_action([o2,o3]), 1700000000001, mainnet=False)
add("order_vault_expires", order_wires_to_order_action([o1]), 1700000000002, vault="0x1719884eb866cb12b2287399b15f7db5e7d775ea", exp=1700000060000)
add("cancel", {"type":"cancel","cancels":[{"a":0,"o":123456789}]}, 1700000000003)
add("cancel_by_cloid", {"type":"cancelByCloid","cancels":[{"asset":110000,"cloid":"0xffffffffffffffffffffffffffffffff"}]}, 1700000000004, mainnet=False)
add("schedule_cancel", {"type":"scheduleCancel","time":1700000300000}, 1700000000005)
add("schedule_cancel_clear", {"type":"scheduleCancel"}, 1700000000006)
add("update_leverage", {"type":"updateLeverage","asset":0,"isCross":True,"leverage":5}, 1700000000007)
print(json.dumps(dict(test_wallet=KEY, address=w.address, cases=cases), indent=1))
