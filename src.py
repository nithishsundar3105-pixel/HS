import os, asyncio, json, urllib.request
from pathlib import Path
from dotenv import load_dotenv
import hypersync
from hypersync import ClientConfig, Query, LogSelection, FieldSelection, LogField

load_dotenv()

# --- CONFIGURATION ---
BSC_URL = "https://bsc.hypersync.xyz"
FACTORY = "0xcA143Ce32Fe78f1f7019d7d551a6402fC5350c73".lower()
WBNB = "0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c".lower()
USDT = "0x55d398326f99059fF775485246999027B3197955".lower()

TOPIC0_PAIR = hypersync.signature_to_topic0("PairCreated(address,address,address,uint256)")
TOPIC0_SYNC = hypersync.signature_to_topic0("Sync(uint112,uint112)")

TARGET_BLOCK = 136821603
CHECKPOINT_FILE = Path("checkpoint.json")
OUTPUT_DIR = Path("data")
OUTPUT_FILE = OUTPUT_DIR / "data.jsonl"

def addr_to_topic(addr):
    return "0x" + "0" * 24 + addr[2:]

WBNB_TOPIC = addr_to_topic(WBNB)
USDT_TOPIC = addr_to_topic(USDT)

def load_checkpoint():
    if CHECKPOINT_FILE.exists():
        return json.loads(CHECKPOINT_FILE.read_text())
    return {"phase": 1, "block": 0, "pools": {}, "reserves": {}}

def save_checkpoint(data):
    CHECKPOINT_FILE.write_text(json.dumps(data))

async def main():
    token = os.getenv("ENVIO_API_TOKEN")
    if not token:
        raise ValueError("Please set ENVIO_API_TOKEN in your .env file")

    # The Rust client handles 429s, exponential backoff, and proactive rate limit 
    # sleeping natively via x-ratelimit-* headers. No manual sleeps needed!
    client = hypersync.HypersyncClient(ClientConfig(
        url=BSC_URL, 
        bearer_token=token,
        http_req_timeout_millis=60000 # Give the server plenty of time to process large chunks
    ))
    
    state = load_checkpoint()
    
    # ==========================================
    # PHASE 1: Discover Pairs
    # ==========================================
    if state["phase"] == 1:
        print(f"--- PHASE 1: Discovering Pairs from block {state['block']} ---")
        current_block = state["block"]
        
        while current_block < TARGET_BLOCK:
            query = Query(
                from_block=current_block,
                to_block=TARGET_BLOCK,
                logs=[LogSelection(address=[FACTORY], topics=[[TOPIC0_PAIR]])],
                field_selection=FieldSelection(log=[LogField.TOPIC1, LogField.TOPIC2, LogField.DATA])
            )
            
            # Fire as fast as the server allows. The Rust backend will auto-retry on 429.
            res = await client.get(query)
            
            for log in res.data.logs:
                if not log.data or len(log.data) < 66: continue
                t1, t2 = log.topics[1], log.topics[2]
                if not t1 or not t2: continue
                
                pair_addr = "0x" + log.data[26:66]
                t1_addr, t2_addr = "0x" + t1[26:66], "0x" + t2[26:66]
                
                is_t1_wbnb, is_t2_wbnb = (t1 == WBNB_TOPIC), (t2 == WBNB_TOPIC)
                is_t1_usdt, is_t2_usdt = (t1 == USDT_TOPIC), (t2 == USDT_TOPIC)
                
                if (is_t1_wbnb and is_t2_usdt) or (is_t1_usdt and is_t2_wbnb):
                    continue

                if pair_addr not in state["pools"]:
                    state["pools"][pair_addr] = {"wbnb": False, "usdt": False, "t0": t1_addr, "t1": t2_addr}
                
                if is_t1_wbnb or is_t2_wbnb: state["pools"][pair_addr]["wbnb"] = True
                if is_t1_usdt or is_t2_usdt: state["pools"][pair_addr]["usdt"] = True

            current_block = res.next_block
            state["block"] = current_block
            save_checkpoint(state)
            print(f"Reached block {current_block} | Pools found: {len(state['pools'])}")
            
        state["phase"] = 2
        state["block"] = 0 
        save_checkpoint(state)

    # ==========================================
    # PHASE 2: Get Latest Reserves (Sync events)
    # ==========================================
    if state["phase"] == 2:
        print(f"--- PHASE 2: Fetching Reserves from block {state['block']} ---")
        current_block = state["block"]
        pool_addresses = list(state["pools"].keys())
        
        # Chunk addresses to avoid HTTP 413 Payload Too Large errors
        chunk_size = 500 
        
        while current_block < TARGET_BLOCK:
            # We query all pools in the current block window
            for i in range(0, len(pool_addresses), chunk_size):
                chunk = pool_addresses[i:i+chunk_size]
                
                query = Query(
                    from_block=current_block,
                    to_block=TARGET_BLOCK,
                    logs=[LogSelection(address=chunk, topics=[[TOPIC0_SYNC]])],
                    field_selection=FieldSelection(log=[LogField.ADDRESS, LogField.DATA])
                )
                
                # No sleeps! Let it rip.
                res = await client.get(query)
                
                for log in res.data.logs:
                    if not log.data or len(log.data) < 130: continue
                    pair = log.address.lower()
                    r0 = int(log.data[2:66], 16)
                    r1 = int(log.data[66:130], 16)
                    state["reserves"][pair] = (r0, r1)
            
            current_block = res.next_block
            state["block"] = current_block
            save_checkpoint(state)
            print(f"Reached block {current_block} | Reserves tracked: {len(state['reserves'])}")
            
        state["phase"] = 3
        save_checkpoint(state)

    # ==========================================
    # PHASE 3 & 4: Pricing & JSONL Export
    # ==========================================
    print("--- PHASE 3 & 4: Fetching Price & Exporting JSONL ---")
    
    wbnb_price = 600.0
    try:
        req = urllib.request.Request(
            "https://api.dexscreener.com/latest/dex/tokens/0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c",
            headers={'User-Agent': 'Mozilla/5.0'}
        )
        with urllib.request.urlopen(req) as response:
            data = json.loads(response.read().decode())
            for pair in data.get('pairs', []):
                if pair.get('chainId') == 'bsc':
                    wbnb_price = float(pair['priceUsd'])
                    break
    except Exception as e:
        print(f"DexScreener failed, using fallback: {e}")
        
    print(f"WBNB Price: ${wbnb_price:.2f} | USDT Price: $1.00")
    
    OUTPUT_DIR.mkdir(exist_ok=True)
    
    with open(OUTPUT_FILE, "w") as f:
        for pair_addr, meta in state["pools"].items():
            wbnb_pool = pair_addr if meta["wbnb"] else "0x000"
            usdt_pool = pair_addr if meta["usdt"] else "0x00"
            
            token_addr = meta["t1"] if meta["t0"] in [WBNB, USDT] else meta["t0"]
            
            reserves = state["reserves"].get(pair_addr)
            
            wbnb_usd, wbnb_bal = "not applicable", "not applicable"
            usdt_usd, usdt_bal = "not applicable", "not applicable"
            cum = 0.0
            
            if reserves:
                r0, r1 = reserves
                is_wbnb_t0 = (meta["t0"] == WBNB)
                is_usdt_t0 = (meta["t0"] == USDT)
                
                if meta["wbnb"]:
                    raw = r0 if is_wbnb_t0 else r1
                    wbnb_bal = raw / 1e18
                    wbnb_usd = wbnb_bal * wbnb_price
                    cum += wbnb_usd
                    
                if meta["usdt"]:
                    raw = r0 if is_usdt_t0 else r1
                    usdt_bal = raw / 1e18
                    usdt_usd = usdt_bal * 1.0
                    cum += usdt_usd
                    
            record = {
                "token_address": token_addr,
                "wbnb_pool_address": wbnb_pool,
                "usdt_pool_address": usdt_pool,
                "wbnb_reserve_value_usd": wbnb_usd,
                "wbnb_reserve_balance": wbnb_bal,
                "usdt_reserve_value_usd": usdt_usd,
                "usdt_reserve_balance": usdt_bal,
                "cumulative": cum if cum > 0 else "not applicable"
            }
            f.write(json.dumps(record) + "\n")
            
    print(f"\n✅ Done! Data saved to {OUTPUT_FILE}")
    if CHECKPOINT_FILE.exists():
        CHECKPOINT_FILE.unlink()

if __name__ == "__main__":
    asyncio.run(main())