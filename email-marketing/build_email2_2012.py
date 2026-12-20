import sys
src=open('/tmp/claude-0/s/474278606120/scratchpad/gen/build.py').read().split('# ---- Email 1')[0]
src=src.replace("SITE+'feed.json'","'/tmp/claude-0/s/474278606120/scratchpad/d2012/feed.json'")
sys.argv=['x','/tmp/claude-0/s/474278606120/scratchpad/out']
exec(src)
def mag(n):
    w='магазин' if n%10==1 and n%100!=11 else ('магазини' if n%10 in (2,3,4) and n%100 not in (12,13,14) else 'магазинів')
    return f'Замовили {n} {w}'
c2='opt_winback_dec26_e2'
hits=[(a,mag(n)) for a,n in [('04883',60),('04714',53),('04862',47),('04522',43),('04718',38),('04590',37),('04893',35),('04686',35)]]
b2=(p('Вітаємо!')+
 p('Хочу поділитися тим, що бачу в замовленнях наших оптових клієнтів. Ми порахували, які моделі магазини <b>замовляють найчастіше</b> — це те, що швидко продається на вітрині.')+
 p('Ось топ за останні 6 тижнів — і все це зараз <b>є в наявності</b> 👇')+grid(hits,c2)+
 '<div style="height:12px"></div>'+
 p('Усі ці прикраси — з медичного золота: не темніють і не викликають алергії. Тому покупці повертаються за ними знову, а у вас вони не залежуються.')+
 p('Замовлення відправляємо <b>в день оформлення</b> — ще встигнете поповнити вітрину до Нового року.')+
 btn('Перейти до каталогу',utm('https://bijboom-opt.com.ua/katalog/',c2,'catalog'))+
 '<div style="height:10px"></div>'+sign())
open('/home/user/keycrm-dashboard/email-marketing/email2.html','w').write(page('Топ моделей, які магазини замовляють найчастіше — усе в наявності',b2).replace('CAMP',c2))
print('ok')
