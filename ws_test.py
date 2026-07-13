import socketio, time
sio = socketio.Client()
count = 0
@sio.on('log_line')
def on_message(data):
    global count
    count += 1
sio.connect('http://localhost:8080')
for _ in range(5):
    time.sleep(1)
    print(f'Count: {count}')
    count = 0
sio.disconnect()
