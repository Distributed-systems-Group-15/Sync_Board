"""Send HTTP and websocket requests"""

import asyncio
from quart import Quart
# Quart is like flask but supports async and websockets. Also looks much clearer than the example code
# https://quart.palletsprojects.com/en/latest/how_to_guides/background_tasks/
app = Quart(__name__)

@app.route('/')
async def hello():
    return 'hello'

app.run()