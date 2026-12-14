import json,sys,html
from urllib.parse import quote
SITE='/tmp/claude-0/s/474278606120/scratchpad/site/'
OUT=sys.argv[1]
feed={x['code']:x for x in json.load(open(SITE+'feed.json')) if x['code']}
VIBER='viber://chat?number=%2B380638631553'
def utm(url,camp,content):
    return f"{url}?utm_source=sendpulse&utm_medium=email&utm_campaign={camp}&utm_content={content}"
def short(name):
    n=name.rsplit('(',1)[0].strip()
    n=n.replace(' з медичного золота','').replace('позолота 18К','18К')
    return n
def card(code,camp,badge=None):
    x=feed[code]; u=utm(x['url'],camp,code)
    b=f'<div style="font:600 11px/1.3 Arial,sans-serif;color:#b0567a;padding:0 0 4px;height:15px">{html.escape(badge) if badge else "&nbsp;"}</div>'
    return f'''<td class="col" width="50%" valign="top" style="padding:8px">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="background:#ffffff;border-radius:12px;border:1px solid #f0e4e8">
<tr><td><a href="{u}" target="_blank"><img src="{x['img']}" width="268" alt="{html.escape(short(x['name']))}" class="pimg" style="display:block;width:100%;max-width:268px;height:auto;border-radius:12px 12px 0 0;border:0"></a></td></tr>
<tr><td class="ptxt" style="padding:12px 14px 16px">{b}
<div class="pname" style="height:38px;overflow:hidden"><a href="{u}" target="_blank" style="font:14px/1.35 Arial,sans-serif;color:#2b2b2b;text-decoration:none">{html.escape(short(x['name']))}</a></div>
<div style="font:12px/1.4 Arial,sans-serif;color:#999;padding:2px 0 8px">арт. {code}</div>
<table class="pb" role="presentation" width="100%" cellpadding="0" cellspacing="0"><tr>
<td style="font:bold 17px Arial,sans-serif;color:#2b2b2b">{html.escape(x['price'])}</td>
<td align="right"><a href="{u}" target="_blank" style="display:inline-block;background:#b0567a;color:#fff;font:bold 13px Arial,sans-serif;text-decoration:none;padding:9px 14px;border-radius:20px">Замовити</a></td>
</tr></table></td></tr></table></td>'''
def grid(items,camp):
    rows=''
    for i in range(0,len(items),2):
        rows+='<tr>'+''.join(card(c,camp,b) for c,b in items[i:i+2])+'</tr>'
    return f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0">{rows}</table>'
def btn(text,url):
    return f'<table role="presentation" align="center" cellpadding="0" cellspacing="0" style="margin:8px auto 4px"><tr><td style="background:#b0567a;border-radius:26px"><a href="{url}" target="_blank" style="display:inline-block;padding:15px 34px;font:bold 16px Arial,sans-serif;color:#fff;text-decoration:none">{text}</a></td></tr></table>'
def p(t): return f'<p style="margin:0 0 14px;font:16px/1.6 Arial,sans-serif;color:#2b2b2b">{t}</p>'
def page(preheader,body):
    return f'''<!DOCTYPE html><html lang="uk"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<style>@media (max-width:620px){{.wrap{{width:100%!important}} .pad{{padding:22px 10px!important}} .col{{padding:5px!important}} .pimg{{max-width:100%!important}} .pb td{{display:block!important;width:100%!important;text-align:left!important}} .pb a{{display:block!important;text-align:center!important;margin-top:8px}} .pname{{height:56px!important}} .ptxt{{padding:10px 10px 12px!important}}}}</style></head>
<body style="margin:0;padding:0;background:#f7f1f3">
<div style="display:none;max-height:0;overflow:hidden;opacity:0">{preheader}&#8204;&nbsp;&#8204;&nbsp;&#8204;&nbsp;&#8204;&nbsp;&#8204;&nbsp;&#8204;&nbsp;</div>
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="background:#f7f1f3"><tr><td align="center" style="padding:24px 10px">
<table role="presentation" class="wrap" width="600" cellpadding="0" cellspacing="0" style="width:600px;max-width:600px">
<tr><td align="center" style="padding:6px 0 18px"><a href="{utm('https://bijboom-opt.com.ua/','CAMP','logo')}" target="_blank" style="font:bold 24px Georgia,serif;letter-spacing:3px;color:#b0567a;text-decoration:none">BIJBOOM<span style="color:#2b2b2b">·OPT</span></a>
<div style="font:12px Arial,sans-serif;color:#999;letter-spacing:1px;padding-top:4px">ювелірна біжутерія оптом</div></td></tr>
<tr><td class="pad" style="background:#fff;border-radius:16px;padding:32px 32px 24px">{body}</td></tr>
<tr><td align="center" style="padding:22px 20px;font:12px/1.6 Arial,sans-serif;color:#999">Bijboom-opt · <a href="https://bijboom-opt.com.ua/" style="color:#999">bijboom-opt.com.ua</a> · Viber <a href="{VIBER}" style="color:#999">063 863 15 53</a><br>Ви отримали цей лист, бо робили замовлення на сайті Bijboom-opt.</td></tr>
</table></td></tr></table></body></html>'''
def sign():
    return p('З теплом,<br><b>Дмитро</b>, Bijboom-opt<br>Viber: <a href="'+VIBER+'" style="color:#b0567a">063 863 15 53</a>')

# ---- Email 1
c1='opt_winback_dec26_e1'
new=[('04883','Беруть 44 магазини'),('04862','Беруть 42 магазини'),('04881',None),('04894',None),('04864',None),('04999',None),('04943',None),('04893',None)]
b1=(p('Вітаємо! 🎄')+
 p('Давненько ви до нас не заглядали, тож хочу коротко поділитися, що нового з\'явилось у Bijboom-opt.')+
 p('За останні тижні ми додали <b>понад 180 новинок</b> — сережки з англійською застібкою, кільця-конго, пусети, хрестики й кафи з медичного золота Xuping. Частина з них уже стала хітами: деякі моделі за півтора місяця замовили понад 40 магазинів.')+
 p('Ось новинки, які розбирають найшвидше 👇')+grid(new,c1)+
 '<div style="height:12px"></div>'+
 p('Зараз найгарячіший сезон: прикраси купують на подарунки до Нового року й Різдва. Ми <b>відправляємо замовлення в день оформлення</b>, тож товар встигне на вашу вітрину до свят.')+
 btn('Дивитися всі новинки',utm('https://bijboom-opt.com.ua/katalog/',c1,'catalog'))+
 '<div style="height:10px"></div>'+
 p('Якщо хочете, щоб я допоміг підібрати асортимент саме під ваш магазин — просто напишіть мені у Viber, підкажу 🙂')+sign())
open(OUT+'/email1.html','w').write(page('Поки вас не було, ми додали понад 180 новинок — частина вже стала хітами',b1).replace('CAMP',c1))

# ---- Email 2
c2='opt_winback_dec26_e2'
hits=[('04714','Замовили 51 магазин'),('04631','Замовили 45 магазинів'),('04522','Замовили 42 магазини'),('04584','Замовили 41 магазин'),('04641','Замовили 40 магазинів'),('04626','Замовили 38 магазинів'),('04640','Замовили 32 магазини'),('04766','Замовили 32 магазини')]
b2=(p('Вітаємо!')+
 p('Хочу поділитися тим, що бачу в замовленнях наших оптових клієнтів. Ми порахували, які моделі магазини <b>дозамовляють найчастіше</b> — а якщо товар беруть повторно, значить, він швидко продається на вітрині.')+
 p('Ось топ за останні 6 тижнів 👇')+grid(hits,c2)+
 '<div style="height:12px"></div>'+
 p('Усі ці прикраси — з медичного золота: не темніють і не викликають алергії. Тому покупці повертаються за ними знову, а у вас вони не залежуються.')+
 p('Замовлення відправляємо <b>в день оформлення</b>.')+
 btn('Перейти до каталогу',utm('https://bijboom-opt.com.ua/katalog/',c2,'catalog'))+
 '<div style="height:10px"></div>'+sign())
open(OUT+'/email2.html','w').write(page('Топ моделей, які магазини дозамовляють найчастіше',b2).replace('CAMP',c2))

# ---- Email 3
c3='opt_winback_dec26_e3'
b3=(p('Вітаємо!')+
 p('Попереду 14 лютого — для прикрас це другий найкращий сезон після Нового року. І я хочу запропонувати вам просту річ.')+
 p('Напишіть мені у Viber кілька слів про ваш магазин: <b>що у вас зараз продається найкраще</b>, у якому ціновому діапазоні та стилі. А я підберу <b>15–20 моделей</b>, які у схожих магазинів розбирають найшвидше, і надішлю добірку з фото та оптовими цінами.')+
 p('Це безкоштовно й ні до чого не зобов\'язує — просто хочу, щоб ваша вітрина продавала якомога краще 💛')+
 btn('Написати у Viber',VIBER)+
 '<p style="margin:4px 0 18px;text-align:center;font:13px Arial,sans-serif;color:#999">або за номером 063 863 15 53</p>'+sign())
open(OUT+'/email3.html','w').write(page('Напишіть, що у вас продається найкраще — підберу, чим доповнити вітрину',b3).replace('CAMP',c3))
print('ok')
