"""
generators.py - synthetic data generators modelled on the Bank of Ceylon (BOC) estate.

EVERYTHING HERE IS FAKE. Names, NICs, account numbers, card numbers and amounts are random.
Real brand names appear only as descriptive labels for source systems / billers / merchants.
"""
import math
import random
import threading
import uuid
from datetime import datetime, timedelta, timezone

LK = timezone(timedelta(hours=5, minutes=30))  # Asia/Colombo


def now():
    return datetime.now(LK)


def iso(dt=None):
    return (dt or now()).isoformat(timespec="milliseconds")


# --------------------------------------------------------------------------- reference data
FIRST = {
    "sin": ["Kasun", "Nuwan", "Chamara", "Dilshan", "Sanjaya", "Thilina", "Ruwan", "Lakshan", "Isuru", "Pasindu",
            "Amila", "Madushan", "Nadeesha", "Sachini", "Tharushi", "Dilini", "Kavindi", "Nimali", "Hasini", "Ishara",
            "Chathuri", "Sandun", "Mahesh", "Roshan", "Janaka", "Priyantha", "Sunil", "Kamal", "Anura", "Wasantha"],
    "tam": ["Karthik", "Suresh", "Ravindran", "Kumaran", "Sivakumar", "Vijay", "Priya", "Anitha", "Kavitha", "Shanthi",
            "Nirmala", "Thevan", "Mathan", "Arun", "Yogeswari"],
    "mus": ["Mohamed", "Ahamed", "Fazil", "Rizwan", "Imran", "Nazeer", "Farhana", "Fathima", "Shaheen", "Rifka",
            "Haseena", "Zameer", "Irfan", "Riyas", "Aslam"],
}
LAST = {
    "sin": ["Perera", "Silva", "Fernando", "Jayasinghe", "Wickramasinghe", "Bandara", "Rathnayake", "Gunawardena",
            "Senanayake", "Dissanayake", "Herath", "Weerasinghe", "Karunaratne", "Amarasinghe", "Pathirana",
            "Samarasinghe", "Liyanage", "Kumara", "Jayawardena", "Ranasinghe"],
    "tam": ["Selvarajah", "Rajendran", "Sivalingam", "Thiyagarajah", "Kandasamy", "Nadarajah", "Balasubramaniam",
            "Ganeshan", "Pillai", "Subramaniam"],
    "mus": ["Cader", "Marikar", "Hameed", "Jaleel", "Rahuman", "Ismail", "Lebbe", "Careem", "Hussain", "Mohideen"],
}
BRANCHES = [  # (district, name)
    ("Colombo", "Colombo City Office"), ("Colombo", "Bambalapitiya"), ("Colombo", "Borella"), ("Colombo", "Maradana"),
    ("Colombo", "Pettah"), ("Colombo", "Nugegoda"), ("Colombo", "Maharagama"), ("Colombo", "Kottawa"),
    ("Colombo", "Moratuwa"), ("Colombo", "Dehiwala"), ("Gampaha", "Gampaha"), ("Gampaha", "Negombo"),
    ("Gampaha", "Kiribathgoda"), ("Kandy", "Kandy City"), ("Kandy", "Peradeniya"), ("Matale", "Matale"),
    ("Nuwara Eliya", "Nuwara Eliya"), ("Galle", "Galle"), ("Matara", "Matara"), ("Hambantota", "Hambantota"),
    ("Hambantota", "Tangalle"), ("Kurunegala", "Kurunegala"), ("Puttalam", "Chilaw"), ("Puttalam", "Puttalam"),
    ("Anuradhapura", "Anuradhapura"), ("Polonnaruwa", "Polonnaruwa"), ("Trincomalee", "Trincomalee"),
    ("Batticaloa", "Batticaloa"), ("Ampara", "Ampara"), ("Ampara", "Kalmunai"), ("Jaffna", "Jaffna"),
    ("Kilinochchi", "Kilinochchi"), ("Vavuniya", "Vavuniya"), ("Mannar", "Mannar"), ("Badulla", "Badulla"),
    ("Badulla", "Bandarawela"), ("Ratnapura", "Ratnapura"), ("Kegalle", "Kegalle"), ("Kalutara", "Kalutara"),
    ("Kalutara", "Panadura"), ("Monaragala", "Monaragala"), ("Nuwara Eliya", "Hatton"), ("Ratnapura", "Embilipitiya"),
]
DSDS = ["Welipitiya", "Thihagoda", "Akmeemana", "Divulapitiya", "Mahawa", "Padukka", "Seethawaka", "Kolonnawa",
        "Thimbirigasyaya", "Panvila", "Thamankaduwa", "Medirigiriya", "Nallur", "Chavakachcheri", "Eravur", "Sammanthurai",
        "Ukuwela", "Pallepola", "Haputale", "Ambalantota", "Kataragama", "Weeraketiya", "Dankotuwa", "Wennappuwa"]
OTHER_BANKS = ["People's Bank", "Commercial Bank", "Sampath Bank", "Hatton National Bank", "National Savings Bank",
               "Seylan Bank", "Nations Trust Bank", "DFCC Bank", "Pan Asia Bank", "Union Bank", "Cargills Bank",
               "Amana Bank", "HSBC", "Standard Chartered", "NDB Bank"]
BILLERS = [("CEB", "electricity"), ("LECO", "electricity"), ("NWSDB", "water"), ("SLT-Mobitel", "telecom"),
           ("Dialog", "telecom"), ("Sri Lanka Insurance", "insurance"), ("Lanka Hospitals", "health"),
           ("Dept of Motor Traffic", "government"), ("IRD Tax", "government"), ("Colombo Municipal Council", "government")]
MERCHANTS = [("Keells", 5411), ("Cargills Food City", 5411), ("Arpico", 5411), ("Glomark", 5411), ("Odel", 5651),
             ("Daraz", 5999), ("PickMe", 4121), ("Ceypetco Fuel", 5541), ("Laugfs Gas", 5984), ("Singer", 5732),
             ("Softlogic Retail", 5732), ("Abans", 5732), ("Pizza Hut", 5814), ("Barista", 5814), ("Sri Lankan Airlines", 4511),
             ("Booking Portal", 4722), ("Lanka Pharmacy", 5912), ("Hemas Pharmacies", 5912), ("Expressway Toll", 4784), ("Uber Eats", 5812)]
FX_BASE = {"USD": 305.0, "EUR": 330.0, "GBP": 385.0, "JPY": 2.05, "INR": 3.6, "AUD": 200.0, "SGD": 235.0,
           "AED": 83.0, "SAR": 81.0, "CHF": 345.0, "CAD": 220.0}
REMIT_COUNTRIES = ["Saudi Arabia", "UAE", "Kuwait", "Qatar", "Italy", "Japan", "South Korea", "UK", "Australia", "Canada", "Malaysia"]
SECTORS = ["Textiles", "Tea Exports", "Construction", "Foods", "Logistics", "Hardware", "Hospitality", "Pharma", "Rubber", "Trading"]
NARRATIONS = ["SALARY CREDIT", "ONLINE TRF", "CASH DEP", "CASH WDL", "CEFTS IN", "CEFTS OUT", "BILL PAY", "STANDING ORDER",
              "CHQ DEP", "INTEREST CR", "POS PURCHASE", "ATM WDL", "QR PAY", "LOAN REPAY", "FEE DEBIT", "REMITTANCE CR"]
CHANNELS = ["TELLER", "ATM", "MOBILE", "INTERNET", "CEFTS", "STANDING_ORDER", "SYSTEM", "AGENT", "CARD", "IPG"]
RESPONSE = [("00", 93.0), ("51", 2.5), ("55", 1.2), ("91", 0.8), ("14", 0.6), ("05", 0.9), ("57", 0.5), ("96", 0.5)]
BINS = {"VISA": ["412345", "453211", "476321"], "MASTERCARD": ["520143", "541187", "557612"]}


class Ctx:
    """Shared synthetic world: customers, accounts, cards, ATMs, agents, merchants, corporates."""

    def __init__(self, seed=42, pool=5000):
        self.seed, self.pool = seed, pool
        self.rng = random.Random(seed)
        self.seq = 0
        self.lock = threading.Lock()
        self.fx = dict(FX_BASE)
        self._build()

    # ----- helpers
    def uid(self):
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def nxt(self, prefix):
        with self.lock:
            self.seq += 1
            return f"{prefix}{self.seq:010d}"

    def digits(self, n):
        return "".join(self.rng.choices("0123456789", k=n))

    def pick(self, seq):
        return self.rng.choice(seq)

    def wpick(self, pairs):
        return self.rng.choices([p[0] for p in pairs], [p[1] for p in pairs])[0]

    def money(self, median, sigma=1.0, lo=10.0, hi=50_000_000.0, round_pct=0.5):
        v = median * math.exp(self.rng.gauss(0, sigma))
        v = min(max(v, lo), hi)
        if self.rng.random() < round_pct and v > 500:
            v = round(v / 500) * 500
        return round(v, 2)

    def chance(self, p):
        return self.rng.random() < p

    # ----- world
    def _build(self):
        r = self.rng
        self.branches = [{"code": f"{i + 1:03d}", "district": d, "name": n} for i, (d, n) in enumerate(BRANCHES)]
        self.customers, self.accounts, self.cards, self.bal = [], {}, [], {}
        for i in range(self.pool):
            eth = r.choices(["sin", "tam", "mus"], [75, 12, 13])[0]
            female = r.random() < 0.5
            year = r.randint(1946, 2008)
            doy = r.randint(1, 365) + (500 if female else 0)
            seg = r.choices(["mass_retail", "affluent", "sme", "corporate", "pensioner", "youth"],
                            [62, 7, 9, 1.5, 8, 12.5])[0]
            br = r.choice(self.branches)
            cust = {
                "customer_id": f"C{i + 1:08d}", "name": f"{r.choice(FIRST[eth])} {r.choice(LAST[eth])}",
                "nic": f"{year}{doy:03d}{self.digits(4)}", "dob_year": year, "gender": "F" if female else "M",
                "mobile": f"+947{r.choice('01245678')}{self.digits(7)}", "segment": seg,
                "branch_code": br["code"], "district": br["district"], "language": {"sin": "si", "tam": "ta", "mus": r.choice(["ta", "en"])}[eth],
                "accounts": [],
            }
            for _ in range(r.choices([1, 2, 3], [60, 30, 10])[0]):
                prod = r.choices(["SAVINGS", "CURRENT", "FIXED_DEPOSIT", "FCA_USD"], [68, 10, 14, 8])[0]
                med = {"mass_retail": 25_000, "affluent": 650_000, "sme": 400_000, "corporate": 5_000_000,
                       "pensioner": 120_000, "youth": 8_000}[seg]
                if prod == "FIXED_DEPOSIT":
                    med *= 4
                no = f"{br['code']}{self.digits(7)}"
                acct = {"account_no": no, "customer_id": cust["customer_id"], "product": prod, "branch_code": br["code"],
                        "ccy": "USD" if prod == "FCA_USD" else "LKR"}
                self.accounts[no] = acct
                self.bal[no] = self.money(med / (300 if prod == "FCA_USD" else 1), 1.1, 100, 5e8, 0.2)
                cust["accounts"].append(no)
            if r.random() < 0.45:
                net = r.choice(list(BINS))
                card = {"card_token": "tok_" + self.digits(12), "bin": r.choice(BINS[net]), "last4": self.digits(4),
                        "network": net, "type": r.choices(["DEBIT", "CREDIT"], [78, 22])[0],
                        "customer_id": cust["customer_id"], "account_no": cust["accounts"][0]}
                self.cards.append(card)
            self.customers.append(cust)
        self.atms = [{"atm_id": f"ATM{i + 1:04d}", "branch_code": r.choice(self.branches)["code"],
                      "type": r.choices(["ATM", "CDM", "CRM"], [60, 15, 25])[0]} for i in range(140)]
        self.agents = [{"agent_id": f"BCA{i + 1:05d}", "dsd": r.choice(DSDS), "kind": r.choices(["SHOP", "POST_OFFICE", "DIGI"], [70, 20, 10])[0]}
                       for i in range(320)]
        self.merchants = [{"mid": f"M{self.digits(8)}", "name": n, "mcc": mcc} for n, mcc in MERCHANTS for _ in range(2)]
        self.corps = [{"corp_id": f"CORP{i + 1:04d}", "name": f"{r.choice(['Lanka', 'Ceylon', 'Serendib', 'Island', 'Mahaweli', 'Taprobane'])} {r.choice(SECTORS)} (Pvt) Ltd"}
                      for i in range(60)]
        self.kiosks = [{"kiosk_id": f"DGC{i + 1:03d}", "centre": r.choice(self.branches)["name"]} for i in range(45)]

    def cust(self):
        return self.rng.choice(self.customers)

    def acct(self, cust=None):
        cust = cust or self.cust()
        return self.accounts[self.rng.choice(cust["accounts"])]

    def card(self):
        return self.rng.choice(self.cards) if self.cards else {"card_token": "tok_000000000000", "bin": "412345", "last4": "0000", "network": "VISA", "type": "DEBIT", "customer_id": "C00000000", "account_no": "0000000000"}

    def post(self, acct_no, dr_cr, amt):
        """Update running balance; returns (amount_applied, balance_after)."""
        with self.lock:
            b = self.bal.get(acct_no, 0.0)
            if dr_cr == "DR":
                amt = min(amt, max(b * 0.9, 10.0))
                b -= amt
            else:
                b += amt
            self.bal[acct_no] = round(b, 2)
            return round(amt, 2), round(b, 2)


# --------------------------------------------------------------------------- registries
EVENTS = {}   # system -> {event_type: (default_weight, fn(c) -> payload)}
BATCH = {}    # system -> {dataset: fn(c, n) -> [payload, ...]}


def ev(system, name, weight):
    def deco(fn):
        EVENTS.setdefault(system, {})[name] = (weight, fn)
        return fn
    return deco


def batch(system, name):
    def deco(fn):
        BATCH.setdefault(system, {})[name] = fn
        return fn
    return deco


def envelope(c, system, event_type, payload, mode="stream", event_time=None):
    return {"event_id": c.uid(), "source_system": system, "event_type": event_type,
            "event_time": iso(event_time), "emitted_at": iso(), "ingest_mode": mode,
            "schema_version": "1.0", "synthetic": True, "payload": payload}


def denoms(c, amount):
    out, rem = {}, int(amount // 10 * 10)
    for n in (5000, 2000, 1000, 500, 100, 50, 20):
        if rem >= n:
            k = rem // n
            if k > 1 and c.chance(0.4):
                k = c.rng.randint(1, k)
            out[str(n)] = k
            rem -= k * n
    if rem:
        out["coins_lkr"] = rem
    return out


def today():
    return now().date().isoformat()


# =========================================================================== CORE BANKING
def _posting(c, dr_cr=None, channel=None):
    a = c.acct()
    dr_cr = dr_cr or c.pick(["DR", "CR"])
    amt, bal = c.post(a["account_no"], dr_cr, c.money(6000, 1.4, 50, 5e7))
    return {"txn_id": c.nxt("CBS"), "account_no": a["account_no"], "customer_id": a["customer_id"], "branch_code": a["branch_code"],
            "dr_cr": dr_cr, "amount": amt, "currency": a["ccy"], "channel": channel or c.pick(CHANNELS),
            "narration": c.pick(NARRATIONS), "value_date": today(), "balance_after": bal}


@ev("core_banking", "account_posting", 80)
def _(c): return _posting(c)


@ev("core_banking", "account_opened", 3)
def _(c):
    cu = c.cust(); a = c.acct(cu)
    return {"account_no": a["account_no"], "customer_id": cu["customer_id"], "product": a["product"], "branch_code": a["branch_code"],
            "currency": a["ccy"], "opening_amount": c.money(5000, 1.2, 500, 5e6), "opened_by": f"USR{c.digits(5)}"}


@ev("core_banking", "standing_order_executed", 6)
def _(c):
    a, b = c.acct(), c.acct()
    return {"so_id": f"SO{c.digits(8)}", "from_account": a["account_no"], "to_account": b["account_no"],
            "amount": c.money(15000, 0.9, 500, 2e6), "status": c.wpick([("EXECUTED", 97), ("INSUFFICIENT_FUNDS", 3)])}


@ev("core_banking", "interest_credited", 4)
def _(c):
    a = c.acct()
    return {"account_no": a["account_no"], "amount": c.money(450, 1.2, 1, 5e5, 0), "rate_pct": c.pick([2.5, 3.0, 4.0, 7.5, 9.0]), "period": "MONTHLY"}


@ev("core_banking", "account_status_changed", 1)
def _(c):
    a = c.acct()
    return {"account_no": a["account_no"], "old_status": "ACTIVE", "new_status": c.pick(["DORMANT", "FROZEN", "CLOSED", "ACTIVE"]),
            "reason": c.pick(["CUSTOMER_REQUEST", "KYC_PENDING", "COURT_ORDER", "INACTIVITY"])}


@batch("core_banking", "daily_balance_snapshot")
def _(c, n):
    keys = c.rng.sample(list(c.accounts), min(n, len(c.accounts)))
    return [{"as_of_date": today(), "account_no": k, "customer_id": c.accounts[k]["customer_id"], "product": c.accounts[k]["product"],
             "currency": c.accounts[k]["ccy"], "ledger_balance": c.bal[k], "available_balance": round(c.bal[k] * 0.98, 2)} for k in keys]


@batch("core_banking", "gl_extract")
def _(c, n):
    gls = [("1001", "Cash in hand"), ("1101", "Balances with CBSL"), ("2001", "Savings deposits"), ("2002", "Fixed deposits"),
           ("3001", "Loans & advances"), ("4001", "Interest income"), ("5001", "Interest expense"), ("6001", "Fee income")]
    out = []
    for _ in range(n):
        g, nm = c.pick(gls); b = c.pick(c.branches); amt = c.money(500000, 1.3, 100, 1e9, 0)
        out.append({"as_of_date": today(), "gl_code": g, "gl_name": nm, "branch_code": b["code"], "debit": amt if c.chance(.5) else 0.0, "credit": amt if c.chance(.5) else 0.0, "currency": "LKR"})
    return out


# =========================================================================== TELLER
def _teller_base(c, kind):
    a = c.acct(); b = c.pick(c.branches); amt = c.money(25000, 1.1, 500, 1e7)
    return {"teller_txn_id": c.nxt("TLR"), "branch_code": a["branch_code"], "teller_id": f"T{c.digits(4)}", "counter_no": c.rng.randint(1, 8),
            "account_no": a["account_no"], "customer_id": a["customer_id"], "txn_type": kind, "amount": amt, "currency": a["ccy"],
            "denominations": denoms(c, amt) if kind.startswith("CASH") else None}


@ev("teller", "cash_deposit", 38)
def _(c): return _teller_base(c, "CASH_DEPOSIT")


@ev("teller", "cash_withdrawal", 32)
def _(c): return _teller_base(c, "CASH_WITHDRAWAL")


@ev("teller", "cheque_deposit", 14)
def _(c):
    p = _teller_base(c, "CHEQUE_DEPOSIT")
    p.update({"cheque_no": c.digits(6), "drawee_bank": c.pick(OTHER_BANKS), "clearing": c.pick(["SAME_DAY", "NORMAL"])}); return p


@ev("teller", "passbook_update", 10)
def _(c):
    a = c.acct()
    return {"teller_txn_id": c.nxt("TLR"), "branch_code": a["branch_code"], "account_no": a["account_no"], "lines_printed": c.rng.randint(1, 30)}


@ev("teller", "fd_opened", 3)
def _(c):
    p = _teller_base(c, "FD_OPEN"); p.update({"tenor_months": c.pick([1, 3, 6, 12, 24, 36, 60]), "rate_pct": c.pick([7.5, 8.0, 8.5, 9.0]), "auto_renew": c.chance(.6)}); return p


@batch("teller", "eod_cash_position")
def _(c, n):
    out = []
    for _ in range(n):
        b = c.pick(c.branches); op = c.money(8e6, .6, 1e6, 1e8, 0); cl = round(op * c.rng.uniform(.7, 1.3), 2)
        out.append({"business_date": today(), "branch_code": b["code"], "teller_id": f"T{c.digits(4)}", "opening_cash": op, "closing_cash": cl,
                    "variance": c.pick([0, 0, 0, 0, 0, -20, 50, 100, -500]), "txn_count": c.rng.randint(20, 400)})
    return out


# =========================================================================== MOBILE (BOC Flex)
def _sess(c, cu=None):
    cu = cu or c.cust()
    return {"session_id": "S" + c.digits(10), "customer_id": cu["customer_id"], "device_id": "dev_" + c.digits(8),
            "device_os": c.wpick([("Android", 78), ("iOS", 22)]), "app_version": c.pick(["5.4.1", "5.4.2", "5.5.0", "5.5.1"]),
            "district": cu["district"]}


@ev("mobile_flex", "login", 28)
def _(c):
    p = _sess(c); p.update({"auth_method": c.wpick([("BIOMETRIC", 55), ("PIN", 40), ("OTP", 5)]), "result": c.wpick([("SUCCESS", 94), ("WRONG_PIN", 4), ("DEVICE_NOT_BOUND", 2)])}); return p


@ev("mobile_flex", "balance_enquiry", 24)
def _(c):
    p = _sess(c); p["account_no"] = c.acct()["account_no"]; return p


@ev("mobile_flex", "fund_transfer", 18)
def _(c):
    p = _sess(c); a = c.acct()
    p.update({"txn_ref": c.nxt("MB"), "from_account": a["account_no"], "transfer_type": c.wpick([("OWN", 15), ("BOC_THIRD_PARTY", 40), ("CEFTS_OTHER_BANK", 45)]),
              "amount": c.money(8000, 1.2, 100, 5e6), "currency": "LKR", "status": c.wpick([("SUCCESS", 96), ("FAILED", 3), ("PENDING", 1)])}); return p


@ev("mobile_flex", "bill_payment", 10)
def _(c):
    p = _sess(c); b = c.pick(BILLERS)
    p.update({"txn_ref": c.nxt("MB"), "biller": b[0], "category": b[1], "amount": c.money(3500, 1.0, 100, 5e5), "status": "SUCCESS"}); return p


@ev("mobile_flex", "qr_payment", 8)
def _(c):
    p = _sess(c); m = c.pick(c.merchants)
    p.update({"txn_ref": c.nxt("QR"), "scheme": "LANKAQR", "merchant": m["name"], "mid": m["mid"], "amount": c.money(2200, 1.0, 50, 2e5)}); return p


@ev("mobile_flex", "tap_and_pay", 5)
def _(c):
    p = _sess(c); m = c.pick(c.merchants)
    p.update({"txn_ref": c.nxt("TP"), "wallet_token": "wt_" + c.digits(10), "merchant": m["name"], "terminal_id": "TID" + c.digits(6), "amount": c.money(1800, 1.0, 50, 1e5)}); return p


@ev("mobile_flex", "instant_loan_application", 1.5)
def _(c):
    p = _sess(c); score = c.rng.randint(300, 900)
    p.update({"application_id": c.nxt("IL"), "requested_amount": c.pick([50000, 100000, 250000, 500000, 1000000]), "ai_score": score,
              "decision": "APPROVED" if score > 560 else c.pick(["DECLINED", "REFER"]), "tenor_months": c.pick([6, 12, 24, 36])}); return p


@ev("mobile_flex", "app_error", 2)
def _(c):
    p = _sess(c); p.update({"error_code": c.pick(["E101_TIMEOUT", "E205_SESSION_EXPIRED", "E310_OTP_FAIL", "E500_BACKEND"]), "screen": c.pick(["home", "transfer", "billpay", "qr"])}); return p


def _usage_summary(c, n):
    feats = ["login", "balance_enquiry", "fund_transfer", "bill_payment", "qr_payment", "tap_and_pay", "loan_apply", "statement"]
    return [{"business_date": today(), "feature": c.pick(feats), "sessions": c.rng.randint(5000, 400000), "unique_users": c.rng.randint(2000, 180000),
             "failures": c.rng.randint(0, 3000), "android_pct": round(c.rng.uniform(70, 82), 1), "avg_latency_ms": c.rng.randint(180, 900)} for _ in range(n)]


BATCH.setdefault("mobile_flex", {})["daily_usage_summary"] = _usage_summary


# =========================================================================== INTERNET BANKING
@ev("internet_banking", "login", 40)
def _(c):
    cu = c.cust(); return {"session_id": "W" + c.digits(10), "customer_id": cu["customer_id"], "browser": c.pick(["Chrome", "Edge", "Firefox", "Safari"]), "mfa": c.pick(["SMS_OTP", "TOKEN"]), "result": c.wpick([("SUCCESS", 95), ("FAILED", 5)])}


@ev("internet_banking", "fund_transfer", 25)
def _(c):
    a = c.acct(); return {"txn_ref": c.nxt("IB"), "customer_id": a["customer_id"], "from_account": a["account_no"], "amount": c.money(25000, 1.3, 100, 1e7),
                          "type": c.wpick([("OWN", 10), ("THIRD_PARTY", 45), ("CEFTS", 45)]), "status": "SUCCESS"}


@ev("internet_banking", "statement_download", 15)
def _(c):
    a = c.acct(); return {"customer_id": a["customer_id"], "account_no": a["account_no"], "format": c.pick(["PDF", "CSV"]), "months": c.pick([1, 3, 6, 12])}


@ev("internet_banking", "beneficiary_added", 8)
def _(c):
    cu = c.cust(); return {"customer_id": cu["customer_id"], "beneficiary_bank": c.pick(OTHER_BANKS + ["Bank of Ceylon"]), "cooling_period_hours": 24}


BATCH.setdefault("internet_banking", {})["daily_usage_summary"] = _usage_summary


# =========================================================================== C FLEX CORPORATE
@ev("cflex_corporate", "bulk_payment_submitted", 20)
def _(c):
    co = c.pick(c.corps); lines = c.rng.randint(5, 3000)
    return {"file_id": c.nxt("BLK"), "corp_id": co["corp_id"], "corporate": co["name"], "payment_type": c.pick(["SALARY", "SUPPLIER", "EPF_ETF", "DIVIDEND"]),
            "lines": lines, "total_amount": c.money(lines * 55000, .4, 1e5, 5e9, 0), "initiated_by": f"U{c.digits(4)}"}


@ev("cflex_corporate", "payment_approved", 30)
def _(c):
    co = c.pick(c.corps); return {"corp_id": co["corp_id"], "payment_ref": c.nxt("CF"), "approval_level": c.rng.randint(1, 3), "approver": f"U{c.digits(4)}", "decision": c.wpick([("APPROVED", 92), ("REJECTED", 8)])}


@ev("cflex_corporate", "rtgs_payment", 8)
def _(c):
    co = c.pick(c.corps); return {"payment_ref": c.nxt("RT"), "corp_id": co["corp_id"], "beneficiary_bank": c.pick(OTHER_BANKS), "amount": c.money(5e6, .9, 1e6, 2e9, .7), "status": "SETTLED"}


@ev("cflex_corporate", "cefts_payment", 25)
def _(c):
    co = c.pick(c.corps); return {"payment_ref": c.nxt("CF"), "corp_id": co["corp_id"], "beneficiary_bank": c.pick(OTHER_BANKS), "amount": c.money(120000, 1.2, 100, 5e6), "status": "SENT"}


@ev("cflex_corporate", "erp_api_pull", 17)
def _(c):
    co = c.pick(c.corps); return {"corp_id": co["corp_id"], "erp": c.pick(["SAP", "Oracle", "Tally", "Odoo", "Custom"]), "endpoint": c.pick(["/statements", "/balances", "/payments/status"]), "records_returned": c.rng.randint(1, 5000)}


@batch("cflex_corporate", "bulk_payment_lines")
def _(c, n):
    co = c.pick(c.corps); fid = c.nxt("BLK")
    return [{"file_id": fid, "corp_id": co["corp_id"], "line_no": i + 1, "beneficiary_account": c.acct()["account_no"], "amount": c.money(85000, .5, 5000, 2e6, .6), "narration": "SALARY " + now().strftime("%b %Y").upper()} for i in range(n)]


# =========================================================================== ATM / CDM / CRM
@ev("atm_network", "atm_withdrawal", 55)
def _(c):
    a = c.pick([x for x in c.atms if x["type"] != "CDM"]); cd = c.card(); rc = c.wpick(RESPONSE)
    return {"atm_id": a["atm_id"], "atm_type": a["type"], "stan": c.digits(6), "card_bin": cd["bin"], "card_last4": cd["last4"], "network": cd["network"],
            "amount": c.pick([1000, 2000, 3000, 5000, 10000, 15000, 20000, 25000, 40000]), "response_code": rc, "approved": rc == "00", "on_us": c.chance(.7)}


@ev("atm_network", "balance_inquiry", 15)
def _(c):
    a = c.pick(c.atms); cd = c.card(); return {"atm_id": a["atm_id"], "card_bin": cd["bin"], "card_last4": cd["last4"], "response_code": c.wpick(RESPONSE)}


@ev("atm_network", "cdm_deposit", 12)
def _(c):
    a = c.pick([x for x in c.atms if x["type"] in ("CDM", "CRM")] or c.atms); amt = c.money(30000, 1, 1000, 2e6)
    return {"atm_id": a["atm_id"], "account_no": c.acct()["account_no"], "amount": amt, "notes": denoms(c, amt), "status": "CREDITED"}


@ev("atm_network", "atm_status", 14)
def _(c):
    a = c.pick(c.atms); lvl = c.rng.randint(0, 100)
    return {"atm_id": a["atm_id"], "state": "OUT_OF_CASH" if lvl < 4 else c.wpick([("IN_SERVICE", 96), ("OFFLINE", 2), ("DEGRADED", 2)]),
            "cash_level_pct": lvl, "cassette_notes_left": {"5000": c.rng.randint(0, 800), "1000": c.rng.randint(0, 2000)}, "journal_printer": c.pick(["OK", "OK", "LOW_PAPER"])}


@ev("atm_network", "hardware_alert", 4)
def _(c):
    a = c.pick(c.atms); return {"atm_id": a["atm_id"], "component": c.pick(["DISPENSER", "CARD_READER", "PIN_PAD", "RECEIPT_PRINTER", "DEPOSIT_MODULE"]), "severity": c.pick(["INFO", "WARN", "CRITICAL"]), "code": "HW" + c.digits(3)}


@batch("atm_network", "cash_replenishment")
def _(c, n):
    return [{"business_date": today(), "atm_id": a["atm_id"], "branch_code": a["branch_code"], "cash_loaded": c.pick([2e6, 3e6, 5e6, 8e6]), "cash_dispensed_24h": c.money(2.5e6, .5, 1e5, 9e6, 0), "cash_retracted": c.rng.randint(0, 20)} for a in c.rng.sample(c.atms, min(n, len(c.atms)))]


# =========================================================================== CARDS
@ev("cards", "auth_request", 70)
def _(c):
    cd = c.card(); m = c.pick(c.merchants); rc = c.wpick(RESPONSE)
    return {"auth_id": c.nxt("AUTH"), "card_token": cd["card_token"], "bin": cd["bin"], "last4": cd["last4"], "network": cd["network"], "card_type": cd["type"],
            "merchant": m["name"], "mid": m["mid"], "mcc": m["mcc"], "amount": c.money(3500, 1.2, 50, 3e6), "currency": c.wpick([("LKR", 90), ("USD", 8), ("EUR", 2)]),
            "entry_mode": c.wpick([("CHIP", 40), ("CONTACTLESS", 30), ("ECOM", 25), ("MAGSTRIPE", 5)]), "response_code": rc, "auth_code": c.digits(6) if rc == "00" else None}


@ev("cards", "card_activated", 6)
def _(c): return {"card_token": c.card()["card_token"], "channel": c.pick(["MOBILE", "ATM", "BRANCH", "IVR"])}


@ev("cards", "card_blocked", 4)
def _(c): return {"card_token": c.card()["card_token"], "reason": c.pick(["LOST", "STOLEN", "FRAUD_SUSPECT", "CUSTOMER_REQUEST"]), "channel": c.pick(["MOBILE", "CALL_CENTRE", "BRANCH"])}


@ev("cards", "threeds_challenge", 12)
def _(c): return {"auth_id": c.nxt("AUTH"), "card_token": c.card()["card_token"], "method": c.pick(["SMS_OTP", "APP_APPROVE"]), "result": c.wpick([("PASSED", 88), ("FAILED", 8), ("TIMEOUT", 4)])}


@ev("cards", "limit_changed", 3)
def _(c): return {"card_token": c.card()["card_token"], "limit_type": c.pick(["DAILY_ATM", "ECOM", "POS"]), "new_limit": c.pick([50000, 100000, 200000, 500000])}


@batch("cards", "clearing_settlement")
def _(c, n):
    out = []
    for _ in range(n):
        cd = c.card(); m = c.pick(c.merchants); amt = c.money(4500, 1.2, 50, 3e6)
        out.append({"settle_date": today(), "network": cd["network"], "auth_id": c.nxt("AUTH"), "bin": cd["bin"], "mid": m["mid"], "gross_amount": amt, "interchange_fee": round(amt * .012, 2), "net_amount": round(amt * .988, 2), "currency": "LKR"})
    return out


# =========================================================================== IPG
@ev("ipg", "payment_initiated", 40)
def _(c):
    m = c.pick(c.merchants); return {"order_id": c.nxt("ORD"), "merchant": m["name"], "mid": m["mid"], "amount": c.money(6500, 1.2, 100, 2e6), "currency": c.wpick([("LKR", 85), ("USD", 15)]), "method": c.pick(["VISA", "MASTERCARD", "BOC_WALLET", "LANKAQR"])}


@ev("ipg", "payment_success", 33)
def _(c):
    m = c.pick(c.merchants); return {"order_id": c.nxt("ORD"), "merchant": m["name"], "amount": c.money(6500, 1.2, 100, 2e6), "auth_code": c.digits(6), "latency_ms": c.rng.randint(800, 6000)}


@ev("ipg", "payment_failed", 6)
def _(c):
    m = c.pick(c.merchants); return {"order_id": c.nxt("ORD"), "merchant": m["name"], "reason": c.pick(["3DS_FAILED", "INSUFFICIENT_FUNDS", "TIMEOUT", "CARD_DECLINED", "USER_CANCELLED"])}


@ev("ipg", "refund", 2)
def _(c):
    m = c.pick(c.merchants); return {"order_id": c.nxt("ORD"), "merchant": m["name"], "amount": c.money(5000, 1, 100, 5e5), "reason": c.pick(["CUSTOMER_RETURN", "DUPLICATE", "CANCELLED_ORDER"])}


@batch("ipg", "merchant_settlement")
def _(c, n):
    out = []
    for m in c.rng.sample(c.merchants, min(n, len(c.merchants))):
        g = c.money(4e6, .8, 1e5, 2e8, 0); out.append({"settle_date": today(), "mid": m["mid"], "merchant": m["name"], "gross": g, "mdr_pct": 1.8, "mdr_amount": round(g * .018, 2), "net": round(g * .982, 2), "txn_count": c.rng.randint(50, 6000)})
    return out


# =========================================================================== BOC CONNECT AGENT BANKING
@ev("boc_connect", "agent_txn", 90)
def _(c):
    ag = c.pick(c.agents); t = c.wpick([("DEPOSIT", 36), ("WITHDRAWAL", 30), ("BILL_PAYMENT", 18), ("MOBILE_RELOAD", 10), ("MONEY_TRANSFER", 6)]); amt = c.money(4000, 1, 100, 5e5)
    return {"txn_id": c.nxt("BC"), "agent_id": ag["agent_id"], "agent_kind": ag["kind"], "dsd": ag["dsd"], "txn_type": t, "amount": amt, "customer_account": c.acct()["account_no"],
            "commission": round(amt * .004, 2), "auth_mode": c.pick(["FINGERPRINT", "PIN", "OTP"]), "status": c.wpick([("SUCCESS", 98), ("FAILED", 2)])}


@ev("boc_connect", "agent_float_topup", 10)
def _(c):
    ag = c.pick(c.agents); return {"agent_id": ag["agent_id"], "amount": c.pick([50000, 100000, 250000, 500000]), "source": c.pick(["BRANCH", "BANK_TRANSFER"])}


@batch("boc_connect", "agent_daily_summary")
def _(c, n):
    out = []
    for ag in c.rng.sample(c.agents, min(n, len(c.agents))):
        ci = c.money(400000, .8, 1e4, 1e7, 0); out.append({"business_date": today(), "agent_id": ag["agent_id"], "dsd": ag["dsd"], "txn_count": c.rng.randint(3, 220), "cash_in": ci, "cash_out": round(ci * c.rng.uniform(.5, 1.1), 2), "commission": round(ci * .004, 2)})
    return out


# =========================================================================== INTERBANK (CEFTS / LankaQR / RTGS / SLIPS)
@ev("interbank", "cefts_outward", 38)
def _(c):
    a = c.acct(); return {"cefts_ref": c.nxt("CEFTS"), "direction": "OUT", "from_account": a["account_no"], "counter_bank": c.pick(OTHER_BANKS), "amount": c.money(15000, 1.3, 100, 5e6), "status": c.wpick([("ACCEPTED", 97), ("REJECTED", 3)])}


@ev("interbank", "cefts_inward", 36)
def _(c):
    a = c.acct(); return {"cefts_ref": c.nxt("CEFTS"), "direction": "IN", "to_account": a["account_no"], "counter_bank": c.pick(OTHER_BANKS), "amount": c.money(15000, 1.3, 100, 5e6), "status": "CREDITED"}


@ev("interbank", "lankaqr_txn", 18)
def _(c):
    m = c.pick(c.merchants); return {"qr_ref": c.nxt("QR"), "merchant": m["name"], "issuer_bank": c.pick(OTHER_BANKS + ["Bank of Ceylon"]), "acquirer_bank": "Bank of Ceylon", "amount": c.money(1800, 1, 50, 2e5)}


@ev("interbank", "rtgs_message", 3)
def _(c):
    return {"rtgs_ref": c.nxt("RTGS"), "direction": c.pick(["IN", "OUT"]), "counter_bank": c.pick(OTHER_BANKS), "amount": c.money(8e6, 1, 1e6, 3e9, .8), "status": "SETTLED"}


@ev("interbank", "slips_item", 5)
def _(c):
    return {"slips_batch": "SL" + c.digits(6), "items": c.rng.randint(10, 800), "total": c.money(3e6, 1, 1e5, 5e8, 0), "type": c.pick(["SALARY", "PENSION", "UTILITY"])}


@batch("interbank", "cefts_net_settlement")
def _(c, n):
    return [{"settle_date": today(), "session": c.rng.randint(1, 6), "counter_bank": b, "debit_total": c.money(5e8, .6, 1e6, 5e9, 0), "credit_total": c.money(5e8, .6, 1e6, 5e9, 0), "txn_count": c.rng.randint(500, 40000)} for b in OTHER_BANKS[:min(n, len(OTHER_BANKS))]]


# =========================================================================== TREASURY (Finacle)
@ev("treasury", "fx_deal", 40)
def _(c):
    ccy = c.pick(list(c.fx)); px = round(c.fx[ccy] * c.rng.uniform(.995, 1.005), 4)
    return {"deal_id": c.nxt("FX"), "pair": f"{ccy}/LKR", "side": c.pick(["BUY", "SELL"]), "notional": c.money(150000, 1.1, 5000, 5e7, .8), "rate": px, "deal_type": c.pick(["SPOT", "FORWARD", "SWAP"]),
            "counterparty": c.pick(OTHER_BANKS + ["CBSL", "Exchange House"]), "dealer": f"DLR{c.digits(3)}", "value_date": (now() + timedelta(days=c.pick([0, 1, 2, 30, 90]))).date().isoformat()}


@ev("treasury", "money_market_deal", 25)
def _(c):
    return {"deal_id": c.nxt("MM"), "instrument": c.pick(["CALL_MONEY", "REPO", "REVERSE_REPO", "STANDING_DEPOSIT"]), "amount": c.money(2e9, .8, 1e8, 3e10, .9), "rate_pct": round(c.rng.uniform(7.5, 9.5), 2), "tenor_days": c.pick([1, 1, 1, 7, 14, 30]), "counterparty": c.pick(OTHER_BANKS + ["CBSL"])}


@ev("treasury", "tbill_trade", 10)
def _(c):
    return {"deal_id": c.nxt("TB"), "instrument": c.pick(["TBILL_91", "TBILL_182", "TBILL_364", "TBOND_3Y", "TBOND_5Y"]), "face_value": c.money(5e8, .9, 1e7, 1e10, .9), "yield_pct": round(c.rng.uniform(8.0, 11.5), 2), "side": c.pick(["BUY", "SELL"]), "market": c.pick(["PRIMARY", "SECONDARY"])}


@ev("treasury", "fx_rate_update", 25)
def _(c):
    ccy = c.pick(list(c.fx)); c.fx[ccy] = round(c.fx[ccy] * (1 + c.rng.gauss(0, .0004)), 4)
    mid = c.fx[ccy]; return {"pair": f"{ccy}/LKR", "buy": round(mid * .985, 4), "sell": round(mid * 1.012, 4), "mid": mid, "source": "SIMULATED_DEALING_DESK"}


@batch("treasury", "fx_rate_card")
def _(c, n):
    return [{"business_date": today(), "pair": f"{k}/LKR", "buy_tt": round(v * .985, 4), "sell_tt": round(v * 1.012, 4), "buy_notes": round(v * .975, 4), "sell_notes": round(v * 1.02, 4)} for k, v in list(c.fx.items())[:max(1, n)]]


@batch("treasury", "eod_positions")
def _(c, n):
    return [{"business_date": today(), "ccy": k, "long_short": c.pick(["LONG", "SHORT"]), "net_open_position": c.money(2e6, 1, 1e4, 5e7, 0), "limit": 5e7, "mtm_lkr": c.money(1e8, 1, 1e5, 3e9, 0)} for k in c.rng.choices(list(c.fx), k=n)]


# =========================================================================== TRADE FINANCE & REMITTANCE
@ev("trade_finance", "remittance_inward", 45)
def _(c):
    a = c.acct(); fx = c.pick(["USD", "SAR", "AED", "EUR", "GBP", "AUD"]); amt = c.money(900, .8, 50, 5e4, .5)
    return {"remit_ref": c.nxt("RM"), "sender_country": c.pick(REMIT_COUNTRIES), "channel": c.pick(["SWIFT", "EXCHANGE_HOUSE", "ONLINE_TRANSFER"]), "currency": fx, "amount_fcy": amt,
            "rate": c.fx.get(fx, 300), "amount_lkr": round(amt * c.fx.get(fx, 300), 2), "beneficiary_account": a["account_no"], "purpose": c.pick(["WORKER_REMITTANCE", "FAMILY_SUPPORT", "INVESTMENT"])}


@ev("trade_finance", "swift_message", 25)
def _(c):
    return {"msg_type": c.pick(["MT103", "MT202", "MT700", "MT799", "MT910"]), "direction": c.pick(["IN", "OUT"]), "correspondent_bic": c.pick(["CHASUS33", "CITIUS33", "DEUTDEFF", "SCBLGB2L", "HSBCHKHH"]), "uetr": c.uid(), "currency": c.pick(["USD", "EUR", "GBP"]), "amount": c.money(25000, 1.4, 100, 5e6)}


@ev("trade_finance", "lc_issued", 12)
def _(c):
    co = c.pick(c.corps); return {"lc_no": c.nxt("LC"), "applicant": co["name"], "currency": c.pick(["USD", "EUR"]), "amount": c.money(120000, 1, 5000, 2e7, .8), "goods": c.pick(["Machinery", "Fuel", "Textile raw materials", "Pharma", "Rice"]), "tenor_days": c.pick([30, 60, 90, 180])}


@ev("trade_finance", "bill_collection", 10)
def _(c):
    co = c.pick(c.corps); return {"bill_ref": c.nxt("BC"), "customer": co["name"], "type": c.pick(["IMPORT", "EXPORT"]), "currency": "USD", "amount": c.money(60000, 1, 1000, 1e7), "status": c.pick(["LODGED", "ACCEPTED", "PAID"])}


@ev("trade_finance", "lc_amended", 8)
def _(c): return {"lc_no": c.nxt("LC"), "amendment": c.pick(["EXTEND_EXPIRY", "INCREASE_AMOUNT", "CHANGE_PORT"]), "approved": c.chance(.9)}


@batch("trade_finance", "lc_outstanding")
def _(c, n):
    return [{"as_of_date": today(), "lc_no": c.nxt("LC"), "applicant": c.pick(c.corps)["name"], "currency": "USD", "outstanding": c.money(150000, 1, 5000, 2e7, 0), "expiry": (now() + timedelta(days=c.rng.randint(5, 180))).date().isoformat()} for _ in range(n)]


# =========================================================================== LENDING
@ev("lending", "application_submitted", 28)
def _(c):
    cu = c.cust(); return {"application_id": c.nxt("LN"), "customer_id": cu["customer_id"], "product": c.wpick([("PERSONAL", 35), ("HOUSING", 12), ("VEHICLE_LEASE", 12), ("SME", 14), ("GOLD_PAWNING", 20), ("EDUCATION", 7)]),
                           "channel": c.pick(["BRANCH", "APPLY_ONLINE", "MOBILE"]), "amount": c.money(450000, 1.2, 10000, 5e7), "tenor_months": c.pick([6, 12, 24, 36, 60, 120, 240])}


@ev("lending", "credit_decision", 22)
def _(c):
    s = c.rng.randint(300, 900); return {"application_id": c.nxt("LN"), "bureau_score": s, "dsr_pct": round(c.rng.uniform(10, 70), 1), "decision": "APPROVED" if s > 560 else c.pick(["DECLINED", "REFER"])}


@ev("lending", "disbursement", 9)
def _(c): return {"loan_id": c.nxt("LA"), "account_no": c.acct()["account_no"], "amount": c.money(400000, 1.2, 10000, 5e7), "rate_pct": round(c.rng.uniform(9, 17), 2)}


@ev("lending", "repayment", 35)
def _(c): return {"loan_id": c.nxt("LA"), "amount": c.money(28000, .9, 500, 2e6), "principal": 0.0, "interest": 0.0, "channel": c.pick(CHANNELS)}


@ev("lending", "arrears_flag", 6)
def _(c): return {"loan_id": c.nxt("LA"), "days_past_due": c.pick([1, 7, 15, 30, 60, 90, 180]), "overdue_amount": c.money(45000, 1.1, 500, 5e6)}


@batch("lending", "portfolio_snapshot")
def _(c, n):
    return [{"as_of_date": today(), "loan_id": c.nxt("LA"), "customer_id": c.cust()["customer_id"], "product": c.pick(["PERSONAL", "HOUSING", "VEHICLE_LEASE", "SME", "GOLD_PAWNING"]), "outstanding": c.money(650000, 1.2, 5000, 1e8, 0),
             "dpd_bucket": c.wpick([("CURRENT", 82), ("1-30", 8), ("31-90", 5), ("90+", 5)]), "stage_ifrs9": c.wpick([(1, 82), (2, 11), (3, 7)])} for _ in range(n)]


# =========================================================================== FRAUD / AML
@ev("fraud_aml", "alert_raised", 60)
def _(c):
    return {"alert_id": c.nxt("AL"), "rule_id": c.pick(["VEL-01", "GEO-04", "STRUCT-02", "NEWBEN-07", "HIGHVAL-03", "DORMANT-09"]), "severity": c.wpick([("LOW", 55), ("MEDIUM", 30), ("HIGH", 15)]), "risk_score": c.rng.randint(1, 100), "customer_id": c.cust()["customer_id"], "channel": c.pick(CHANNELS)}


@ev("fraud_aml", "case_opened", 15)
def _(c): return {"case_id": c.nxt("CS"), "alert_count": c.rng.randint(1, 8), "analyst": f"AN{c.digits(3)}", "type": c.pick(["FRAUD", "AML", "SANCTIONS"])}


@ev("fraud_aml", "sanctions_screening", 20)
def _(c): return {"screen_id": c.nxt("SC"), "name_screened": c.cust()["name"], "list": c.pick(["UN", "OFAC", "EU", "LOCAL_PEP"]), "match_score": c.rng.randint(0, 100), "hit": c.chance(.03)}


@ev("fraud_aml", "str_filed", 2)
def _(c): return {"str_id": c.nxt("STR"), "case_id": c.nxt("CS"), "filed_to": "FIU", "reason": c.pick(["STRUCTURING", "UNUSUAL_CASH", "TRADE_BASED_ML", "RAPID_MOVEMENT"])}


@ev("fraud_aml", "card_fraud_block", 3)
def _(c): return {"card_token": c.card()["card_token"], "trigger": c.pick(["GEO_VELOCITY", "ECOM_BURST", "TEST_TXN_PATTERN"]), "auto_blocked": True}


@batch("fraud_aml", "watchlist_screening_results")
def _(c, n):
    return [{"run_date": today(), "customer_id": c.cust()["customer_id"], "list": c.pick(["UN", "OFAC", "EU", "LOCAL_PEP"]), "match_score": c.rng.randint(0, 100), "disposition": c.wpick([("CLEARED", 96), ("ESCALATED", 3), ("TRUE_MATCH", 1)])} for _ in range(n)]


# =========================================================================== CRM / KYC
@ev("customer_kyc", "customer_created", 25)
def _(c):
    cu = c.cust(); return {"customer_id": cu["customer_id"], "name": cu["name"], "nic": cu["nic"], "mobile": cu["mobile"], "segment": cu["segment"], "channel": c.wpick([("BRANCH", 55), ("DIGITAL_ONBOARDING", 30), ("BOC_CONNECT", 15)]), "branch_code": cu["branch_code"]}


@ev("customer_kyc", "kyc_updated", 30)
def _(c): return {"customer_id": c.cust()["customer_id"], "doc_type": c.pick(["NIC", "PASSPORT", "DRIVING_LICENCE", "UTILITY_BILL"]), "status": c.wpick([("VERIFIED", 90), ("PENDING", 7), ("REJECTED", 3)])}


@ev("customer_kyc", "ekyc_verification", 20)
def _(c): return {"customer_id": c.cust()["customer_id"], "liveness_score": round(c.rng.uniform(.5, 1), 3), "face_match_score": round(c.rng.uniform(.6, 1), 3), "result": c.wpick([("PASS", 92), ("MANUAL_REVIEW", 6), ("FAIL", 2)])}


@ev("customer_kyc", "contact_changed", 15)
def _(c): return {"customer_id": c.cust()["customer_id"], "field": c.pick(["MOBILE", "EMAIL", "ADDRESS"]), "channel": c.pick(["BRANCH", "MOBILE", "CALL_CENTRE"])}


@ev("customer_kyc", "risk_rating_changed", 5)
def _(c): return {"customer_id": c.cust()["customer_id"], "old": c.pick(["LOW", "MEDIUM"]), "new": c.pick(["MEDIUM", "HIGH"]), "trigger": c.pick(["PEP_MATCH", "TXN_PROFILE", "PERIODIC_REVIEW"])}


@batch("customer_kyc", "customer_master_delta")
def _(c, n):
    out = []
    for cu in c.rng.sample(c.customers, min(n, len(c.customers))):
        out.append({"as_of_date": today(), "customer_id": cu["customer_id"], "name": cu["name"], "nic": cu["nic"], "dob_year": cu["dob_year"], "gender": cu["gender"], "mobile": cu["mobile"],
                    "segment": cu["segment"], "branch_code": cu["branch_code"], "district": cu["district"], "language": cu["language"], "account_count": len(cu["accounts"])})
    return out


# =========================================================================== CONTACT CENTRE (1975, WhatsApp, Live chat)
@ev("contact_center", "call_received", 40)
def _(c): return {"call_id": c.nxt("CALL"), "queue": c.pick(["CARDS", "DIGITAL", "ACCOUNTS", "LOANS", "GENERAL"]), "language": c.wpick([("si", 55), ("ta", 15), ("en", 30)]), "wait_sec": c.rng.randint(0, 240), "customer_id": c.cust()["customer_id"] if c.chance(.7) else None}


@ev("contact_center", "call_ended", 38)
def _(c): return {"call_id": c.nxt("CALL"), "duration_sec": c.rng.randint(30, 900), "disposition": c.wpick([("RESOLVED", 78), ("ESCALATED", 12), ("ABANDONED", 10)]), "agent_id": f"AG{c.digits(3)}"}


@ev("contact_center", "chat_started", 12)
def _(c): return {"chat_id": c.nxt("CH"), "channel": c.wpick([("WHATSAPP", 60), ("LIVE_CHAT", 30), ("META_BANKING", 10)]), "intent": c.pick(["BALANCE", "CARD_BLOCK", "LOAN_INFO", "BRANCH_LOCATOR", "FX_RATES"]), "bot_resolved": c.chance(.6)}


@ev("contact_center", "ticket_created", 8)
def _(c): return {"ticket_id": c.nxt("TK"), "category": c.pick(["FAILED_TXN", "CARD", "ATM_DISPUTE", "CHARGES", "SERVICE"]), "priority": c.pick(["P3", "P3", "P2", "P1"]), "customer_id": c.cust()["customer_id"]}


@ev("contact_center", "csat_survey", 5)
def _(c): return {"interaction_id": c.nxt("CH"), "score": c.wpick([(5, 40), (4, 30), (3, 15), (2, 8), (1, 7)]), "channel": c.pick(["VOICE", "WHATSAPP", "CHAT"])}


@batch("contact_center", "daily_interaction_summary")
def _(c, n):
    return [{"business_date": today(), "queue": c.pick(["CARDS", "DIGITAL", "ACCOUNTS", "LOANS", "GENERAL"]), "offered": c.rng.randint(200, 6000), "answered": c.rng.randint(150, 5500), "avg_handle_sec": c.rng.randint(120, 420), "sla_pct": round(c.rng.uniform(70, 98), 1)} for _ in range(n)]


# =========================================================================== DIGI CENTRES / KIOSKS
@ev("digi_centre", "kiosk_txn", 50)
def _(c):
    k = c.pick(c.kiosks); return {"kiosk_id": k["kiosk_id"], "centre": k["centre"], "service": c.pick(["BALANCE", "STATEMENT", "BILL_PAY", "CARD_REQUEST", "FD_OPEN", "CHEQUE_BOOK"]), "customer_id": c.cust()["customer_id"], "status": c.wpick([("SUCCESS", 97), ("FAILED", 3)])}


@ev("digi_centre", "smart_passbook_print", 25)
def _(c):
    k = c.pick(c.kiosks); return {"kiosk_id": k["kiosk_id"], "account_no": c.acct()["account_no"], "lines": c.rng.randint(1, 40)}


@ev("digi_centre", "recycler_event", 15)
def _(c):
    k = c.pick(c.kiosks); return {"kiosk_id": k["kiosk_id"], "event": c.pick(["DEPOSIT", "WITHDRAWAL", "CASSETTE_FULL", "CASSETTE_LOW"]), "amount": c.money(20000, 1, 1000, 1e6)}


@ev("digi_centre", "footfall", 10)
def _(c):
    k = c.pick(c.kiosks); return {"centre": k["centre"], "visitors_last_15m": c.rng.randint(0, 40)}


@batch("digi_centre", "kiosk_daily_summary")
def _(c, n):
    return [{"business_date": today(), "kiosk_id": k["kiosk_id"], "txn_count": c.rng.randint(5, 300), "uptime_pct": round(c.rng.uniform(92, 100), 2), "paper_low": c.chance(.1)} for k in c.rng.sample(c.kiosks, min(n, len(c.kiosks)))]


# =========================================================================== GL / FINANCE (batch-first)
@ev("gl_finance", "journal_entry", 100)
def _(c):
    b = c.pick(c.branches); amt = c.money(250000, 1.3, 100, 1e9, 0)
    return {"journal_id": c.nxt("JV"), "branch_code": b["code"], "cost_centre": f"CC{c.digits(3)}", "dr_gl": c.pick(["1001", "1101", "3001", "5001"]), "cr_gl": c.pick(["2001", "2002", "4001", "6001"]), "amount": amt, "narration": c.pick(["EOD ACCRUAL", "FEE SWEEP", "SUSPENSE CLEARING", "INTER-BRANCH"])}


@batch("gl_finance", "journal_entries")
def _(c, n): return [EVENTS["gl_finance"]["journal_entry"][1](c) | {"posting_date": today()} for _ in range(n)]


@batch("gl_finance", "trial_balance")
def _(c, n):
    return [{"as_of_date": today(), "gl_code": f"{c.rng.randint(1, 9)}{c.digits(3)}", "branch_code": c.pick(c.branches)["code"], "closing_dr": c.money(5e7, 1, 0, 1e10, 0), "closing_cr": c.money(5e7, 1, 0, 1e10, 0)} for _ in range(n)]


# =========================================================================== INFRA / SECURITY LOGS
HOSTS = ["icbs-prod-01", "icbs-dr-01", "ib-web-03", "mb-api-02", "mb-api-05", "atm-sw-01", "ipg-gw-02", "db-primary", "cflex-app-01", "cards-sw-02"]


@ev("infra_logs", "app_log", 45)
def _(c): return {"host": c.pick(HOSTS), "level": c.wpick([("INFO", 80), ("WARN", 15), ("ERROR", 5)]), "service": c.pick(["auth", "payments", "ledger", "notify", "gateway"]), "trace_id": c.digits(16), "message": c.pick(["request completed", "slow downstream", "retry scheduled", "connection reset", "cache miss"])}


@ev("infra_logs", "host_metric", 35)
def _(c): return {"host": c.pick(HOSTS), "cpu_pct": round(c.rng.uniform(5, 95), 1), "mem_pct": round(c.rng.uniform(30, 92), 1), "p95_latency_ms": c.rng.randint(20, 1200), "tps": c.rng.randint(1, 900)}


@ev("infra_logs", "ids_alert", 10)
def _(c): return {"sensor": c.pick(["perimeter-fw-01", "dmz-ips-02"]), "signature": c.pick(["SQLi attempt", "Port scan", "Brute force SSH", "Malformed TLS"]), "severity": c.pick(["LOW", "MEDIUM", "HIGH"]), "src_zone": c.pick(["INTERNET", "PARTNER", "BRANCH_WAN"]), "action": c.pick(["BLOCKED", "ALERTED"])}


@ev("infra_logs", "db_slow_query", 10)
def _(c): return {"host": "db-primary", "duration_ms": c.rng.randint(1000, 30000), "table": c.pick(["TXN_LOG", "ACCT_MASTER", "GL_BAL", "CARD_AUTH"]), "rows_examined": c.rng.randint(10_000, 20_000_000)}


@batch("infra_logs", "hourly_capacity_metrics")
def _(c, n):
    return [{"hour": (now() - timedelta(hours=i % 24)).strftime("%Y-%m-%dT%H:00"), "host": c.pick(HOSTS), "cpu_avg": round(c.rng.uniform(10, 80), 1), "cpu_max": round(c.rng.uniform(60, 99), 1), "disk_used_pct": round(c.rng.uniform(40, 90), 1)} for i in range(n)]


# =========================================================================== CATALOGUE
# basis: public = stated in BOC/vendor/press material; reported = third-party report; inferred = typical for a bank this size
SYSTEMS = [
    dict(id="core_banking", name="Core Banking (ICBS / Fiserv Signature)", category="Core", vendor="Fiserv Signature (core) - 'International Comprehensive Banking System'", basis="public",
         note="Cabinet paper (Jul 2026) calls the current core the International Comprehensive Banking System (~22 yrs, retail + corporate + overseas branches); Fiserv announced Signature core and Teller upgrades. A replacement core is in procurement (US$10m, 5 yrs).", rate=6, size=1000),
    dict(id="teller", name="Branch Teller System", category="Branch", vendor="Fiserv Teller", basis="public",
         note="Fiserv upgraded BOC's front-end Teller system alongside Signature.", rate=3, size=300),
    dict(id="mobile_flex", name="BOC Flex Mobile Banking", category="Digital", vendor="In-house / partners", basis="public",
         note="BOC Flex app: transfers, bills, LankaQR, Tap & Pay wallet, AI instant loans; won 2026 Digital CX Awards.", rate=8, size=500),
    dict(id="internet_banking", name="Internet Banking (Web)", category="Digital", vendor="In-house / partners", basis="public",
         note="Annual report cites upgraded internet banking application and Apply-Online loans via web.", rate=2, size=300),
    dict(id="cflex_corporate", name="C Flex Corporate Online Banking", category="Digital", vendor="BOC", basis="public",
         note="Bulk payments, BOC-to-BOC, CEFTS, RTGS, USD Online, approval workflows, ERP integration, escrow.", rate=0.5, size=800),
    dict(id="atm_network", name="ATM / CDM / CRM Network", category="Channels", vendor="ATM switch + terminals", basis="public",
         note="BOC reports 2,500+ touchpoints incl. ATMs, cash deposit & recycling machines.", rate=4, size=140),
    dict(id="cards", name="Card Management & Authorisation", category="Cards", vendor="Card switch (Visa / Mastercard)", basis="public",
         note="BOC issued Sri Lanka's first Visa credit card (1989); debit & credit cards used globally.", rate=6, size=800),
    dict(id="ipg", name="BOC Internet Payment Gateway (IPG)", category="Payments", vendor="BOC IPG", basis="public",
         note="E-commerce acquiring (e.g. Sri Lankan Airlines), multi-currency, multi-channel.", rate=1.5, size=40),
    dict(id="boc_connect", name="BOC Connect Agent Banking", category="Channels", vendor="In-house + Sri Lanka Post", basis="public",
         note="Agent banking centres in all 331 DS divisions: deposits, withdrawals, bills, reloads, transfers.", rate=2, size=320),
    dict(id="interbank", name="Interbank Payments (CEFTS / LankaQR / RTGS / SLIPS)", category="Payments", vendor="LankaPay / CBSL rails", basis="public",
         note="C Flex article confirms CEFTS and RTGS; LankaQR and SLIPS are standard Sri Lankan rails (inferred participation).", rate=3, size=15),
    dict(id="treasury", name="Treasury (Finacle)", category="Treasury", vendor="Infosys Finacle 11.2.1", basis="public",
         note="Finacle Treasury went live Sep/Oct 2015 with MillenniumIT.", rate=0.3, size=11),
    dict(id="trade_finance", name="Trade Finance & Remittances", category="Treasury", vendor="Finastra Fusion Essence (reported)", basis="reported",
         note="Finastra case study: Fusion Essence for retail, treasury and trade finance. Remittance tracker mentioned in annual report.", rate=0.3, size=200),
    dict(id="lending", name="Loan Origination & Servicing", category="Lending", vendor="Apply Online / AI instant loan", basis="public",
         note="Apply-Online loans and AI-powered instant loans via BOC Flex.", rate=0.5, size=800),
    dict(id="fraud_aml", name="Fraud & AML Monitoring", category="Risk", vendor="Clari5 (reported)", basis="reported",
         note="Third-party database lists Clari5 as a BOC vendor; unverified by BOC.", rate=1, size=400),
    dict(id="customer_kyc", name="CRM / KYC / Digital Onboarding", category="Customer", vendor="In-house / inferred", basis="inferred",
         note="Annual report: self-registration with NIC & mobile; digital onboarding assumed.", rate=0.7, size=500),
    dict(id="contact_center", name="1975 Contact Centre, WhatsApp & Live Chat", category="Service", vendor="Contact-centre platform", basis="public",
         note="24x7 Contact Centre (1975), WhatsApp banking, Live Chat, Meta banking.", rate=1.2, size=30),
    dict(id="digi_centre", name="Digi Centres, Kiosks & Smart Passbook", category="Channels", vendor="Self-service kiosks", basis="public",
         note="Digi Centres, self-service kiosks, Smart Passbook and Smart FD named in management profile.", rate=0.4, size=45),
    dict(id="gl_finance", name="General Ledger & Finance", category="Finance", vendor="Inferred", basis="inferred",
         note="Batch-first system: EOD journals, trial balance, regulatory returns.", rate=0, size=1500),
    dict(id="infra_logs", name="Infrastructure, Security & App Logs", category="Platform", vendor="IBM Power (reported), IPS/IDS", basis="reported",
         note="BOC runs IBM Power servers for live/DR; annual report cites IPS/IDS perimeter security.", rate=6, size=500),
]
