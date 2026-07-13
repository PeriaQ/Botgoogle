import re

with open("/home/ubuntu/bot/.env", "r") as f:
    content = f.read()

content = re.sub(r"^AMR_TREND_ADX_MIN=.*", "AMR_TREND_ADX_MIN=0", content, flags=re.MULTILINE)
content = re.sub(r"^AMR_MIN_SCORE=.*", "AMR_MIN_SCORE=0", content, flags=re.MULTILINE)
content = re.sub(r"^AMR_RSI_HTF_MIN_SHORT=.*", "AMR_RSI_HTF_MIN_SHORT=0", content, flags=re.MULTILINE)
content = re.sub(r"^AMR_RSI_HTF_MAX_LONG=.*", "AMR_RSI_HTF_MAX_LONG=100", content, flags=re.MULTILINE)

with open("/home/ubuntu/bot/.env", "w") as f:
    f.write(content)
