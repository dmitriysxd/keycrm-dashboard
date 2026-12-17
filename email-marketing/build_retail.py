import json,sys
src=open('/tmp/claude-0/s/474278606120/scratchpad/gen/build.py').read().split('# ---- Email 1')[0]
src=src.replace("SITE+'feed.json'","'/tmp/claude-0/s/474278606120/scratchpad/r1812/feed.json'")
src=src.replace('ювелірна біжутерія оптом','прикраси з медичного золота')
src=src.replace('бо робили замовлення на сайті Bijboom-opt.','бо робили замовлення на сайті Bijboom-opt.<br><a href="{{unsubscribe_url}}" style="color:#999">Відписатися від розсилки</a>' if False else 'бо робили замовлення на сайті Bijboom-opt.')
exec(src)
sel=json.load(open('/tmp/claude-0/s/474278606120/scratchpad/r1812/sel.json'))
c='retail_gifts_1812'
items=[(x['code'],f"Обрали {x['buyers']} покупців") for x in sel]
b=(p('Вітаємо! 🎄')+
 p('Свята вже зовсім близько, і якщо ви ще шукаєте подарунок — мамі, подрузі, сестрі чи собі — ми зібрали прикраси, які найчастіше обирають наші покупці.')+
 p('Усі вони з <b>медичного золота Xuping</b>: не темніють, не викликають алергії й виглядають як справжні ювелірні вироби. Такий подарунок носять щодня, а не ховають у шухляду.')+
 p('Найпопулярніше цього місяця 👇')+grid(items,c)+
 '<div style="height:12px"></div>'+
 p('🎁 <b>Встигніть до свят:</b> ми відправляємо замовлення в день оформлення, тож подарунок приїде вчасно.')+
 btn('Обрати подарунок',utm('https://bijboom-opt.com.ua/katalog/',c,'catalog'))+
 '<div style="height:10px"></div>'+sign())
out=page('Прикраси з медичного золота: не темніють, не викликають алергії. Відправимо сьогодні',b).replace('CAMP',c)
open(sys.argv[1],'w').write(out); print(len(out))
