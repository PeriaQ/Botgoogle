from dotenv import load_dotenv
import os
load_dotenv('.env')
print('USE_TESTNET:', os.getenv('USE_TESTNET'))
