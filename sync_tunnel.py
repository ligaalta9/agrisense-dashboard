import re,time,paho.mqtt.client as mqtt
url=''
for _ in range(25):
 time.sleep(1)
 try:
  log=open('cf.log',encoding='utf-8',errors='ignore').read()
  m=re.search(r'https://[a-zA-Z0-9-]+\.trycloudflare\.com',log)
  if m:url=m.group(0);break
 except Exception:pass
print('URL Aktif:',url)
if url:
 env=open('.env',encoding='utf-8').read()
 env=re.sub(r'^PUBLIC_TUNNEL_URL=.*','PUBLIC_TUNNEL_URL='+url,env,flags=re.M) if 'PUBLIC_TUNNEL_URL=' in env else env+chr(10)+'PUBLIC_TUNNEL_URL='+url
 open('.env','w',encoding='utf-8').write(env)
 c=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2);c.connect('broker.hivemq.com',1883,60);c.loop_start();c.publish('agrisense/config/tunnel_url',url,qos=1,retain=True).wait_for_publish(5);time.sleep(1);c.loop_stop()