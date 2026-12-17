import sys
src=open('/tmp/claude-0/s/474278606120/scratchpad/gen/build.py').read().split('# ---- Email 1')[0]
src=src.replace("SITE+'feed.json'","'/tmp/claude-0/s/474278606120/scratchpad/r1812/feed.json'")
exec(src)
def pl(n): return 'магазин' if n%10==1 and n%100!=11 else ('магазини' if n%10 in (2,3,4) and n%100 not in (12,13,14) else 'магазинів')
sel=[('05053',3),('05064',3),('05008',7),('05075',2),('05068',2),('05071',2),('05083',0),('05079',0),('05059',0),('05028',2),('05026',0),('05060',3)]
c='opt_digest_1812'
items=[(k,f'Вже беруть {n} {pl(n)}' if n>=2 else 'Новинка') for k,n in sel]
b=(p('Вітаємо!')+
 p('Ділимося новинками цього тижня в Bijboom-opt: нові кільця, пусети, сережки й комплекти з медичного золота Xuping. Частину з них уже замовляють інші магазини 👇')+
 grid(items,c)+'<div style="height:12px"></div>'+
 p('Ми <b>відправляємо замовлення в день оформлення</b>, тож новинки ще встигнуть на вашу вітрину до свят.')+
 btn('Дивитися всі новинки',utm('https://bijboom-opt.com.ua/katalog/',c,'catalog'))+
 '<div style="height:6px"></div>'+
 p('<span style="color:#777;font-size:14px">Тепер щовівторка ми надсилатимемо вам коротку добірку свіжих новинок — щоб ви першими бачили, що з\'явилось.</span>')+
 sign())
out=page('Нові кільця, пусети й комплекти — частину вже замовляють магазини',b).replace('CAMP',c)
open(sys.argv[1],'w').write(out); print(len(out))
