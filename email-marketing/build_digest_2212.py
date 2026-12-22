import sys,json,re
src=open('/tmp/claude-0/s/474278606120/scratchpad/gen/build.py').read().split('# ---- Email 1')[0]
src=src.replace("SITE+'feed.json'","'/tmp/claude-0/s/474278606120/scratchpad/d2112/feed.json'")
exec(src)
for x in feed.values():
    if '05084'<=x['code']<='05088': x['img']=re.sub(r'\.jpg$','.jpeg',x['img'])
    x['name']=x['name'].replace('Каблучка','Каблучка')
def pl(n): return 'магазин' if n%10==1 and n%100!=11 else ('магазини' if n%10 in (2,3,4) and n%100 not in (12,13,14) else 'магазинів')
rings=[('05108',7),('05104',6),('05097',5),('05090',5),('05103',4),('05102',4),('05092',4),('05100',4),('05096',3),('05091',3)]
fallon=[('05086',18),('05085',15)]
c='opt_newarrivals_2212'
lab=lambda k,n:(k,f'Вже беруть {n} {pl(n)}' if n>=2 else 'Новинка')
b=(p('Вітаємо!')+
 p('Цього тижня на сайті — <b>20 нових каблучок Xuping</b> з медичного золота, у різних розмірах. Вони з\'явилися лише кілька днів тому, а магазини вже їх замовляють 👇')+
 grid([lab(*x) for x in rings],c)+'<div style="height:14px"></div>'+
 p('А колекція <b>Fallon</b>, про яку ми писали минулого тижня, стала хітом тижня — її вже замовляють десятки магазинів:')+
 grid([lab(*x) for x in fallon],c)+'<div style="height:12px"></div>'+
 p('Замовлення <b>відправляємо в день оформлення</b> — ще встигнете поповнити вітрину до Нового року.')+
 btn('Дивитися всі новинки',utm('https://bijboom-opt.com.ua/katalog/',c,'catalog'))+
 '<div style="height:10px"></div>'+sign())
out=page('20 нових каблучок Xuping — магазини вже замовляють + хіт тижня Fallon',b).replace('CAMP',c)
open(sys.argv[1],'w').write(out); print(len(out))
