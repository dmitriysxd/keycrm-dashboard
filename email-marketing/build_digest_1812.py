import sys
src=open('/tmp/claude-0/s/474278606120/scratchpad/gen/build.py').read().split('# ---- Email 1')[0]
src=src.replace("SITE+'feed.json'","'/tmp/claude-0/s/474278606120/scratchpad/n1712/feed_all.json'")
exec(src)
def pl(n): return 'магазин' if n%10==1 and n%100!=11 else ('магазини' if n%10 in (2,3,4) and n%100 not in (12,13,14) else 'магазинів')
fallon=[('05084',0),('05085',0),('05086',0),('05087',0),('05088',0),('05053',3)]
rest=[('05008',7),('05064',3),('05075',2),('05068',2),('05071',2),('05083',0),('05028',2),('05060',3)]
c='opt_digest_1812'
lab=lambda k,n:(k,f'Вже беруть {n} {pl(n)}' if n>=2 else 'Новинка')
b=(p('Вітаємо!')+
 p('Ділимося новинками цього тижня в Bijboom-opt. Щойно на сайті — <b>нова колекція Fallon</b> з медичного золота: сережки й кулон, які ви ще ніде в нас не бачили 👇')+
 grid([lab(*x) for x in fallon],c)+'<div style="height:14px"></div>'+
 p('А ще — нові кільця, пусети, ланцюжки й комплекти Xuping. Частину з них уже замовляють інші магазини:')+
 grid([lab(*x) for x in rest],c)+'<div style="height:12px"></div>'+
 p('Ми <b>відправляємо замовлення в день оформлення</b>, тож новинки ще встигнуть на вашу вітрину до свят.')+
 btn('Дивитися всі новинки',utm('https://bijboom-opt.com.ua/katalog/',c,'catalog'))+
 '<div style="height:6px"></div>'+
 p('<span style="color:#777;font-size:14px">Тепер щовівторка ми надсилатимемо вам коротку добірку свіжих новинок — щоб ви першими бачили, що з\'явилось.</span>')+
 sign())
out=page('Нова колекція Fallon + кільця, пусети й комплекти, які вже замовляють магазини',b).replace('CAMP',c)
open(sys.argv[1],'w').write(out); print(len(out))
