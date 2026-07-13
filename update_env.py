import re
with open('/home/ubuntu/bot/.env', 'r') as f:
    content = f.read()

if 'AMR_PULLBACK_TIMEOUT_MIN' in content:
    content = re.sub(r'AMR_PULLBACK_TIMEOUT_MIN=\d+', 'AMR_PULLBACK_TIMEOUT_MIN=10', content)
else:
    content += '\nAMR_PULLBACK_TIMEOUT_MIN=10\n'

with open('/home/ubuntu/bot/.env', 'w') as f:
    f.write(content)
print("Updated .env AMR_PULLBACK_TIMEOUT_MIN=10")
