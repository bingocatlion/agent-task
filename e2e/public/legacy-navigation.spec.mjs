import {once} from 'node:events';
import {createServer} from 'node:http';
import {expect,test} from '@playwright/test';
import {openLegacyWorkspace} from './helpers.mjs';

for(const [name,followup] of [
  ['reopens the requested compatibility route after the execution redirect',false],
  ['accepts the requested compatibility route when a second redirect already opened it',true],
]){
  test(name,async({browser})=>{
    const target='/?mantisLegacy=1#/settings';
    let requests=0;
    let events;
    let page;
    let automaticRedirect;
    const connected=Promise.withResolvers();
    const server=createServer((req,res)=>{
      const url=new URL(req.url,'http://127.0.0.1');
      if(url.pathname==='/events'){
        res.writeHead(200,{'Content-Type':'text/event-stream'});
        res.write(': connected\n\n');
        events=res;
        connected.resolve();
        return;
      }
      res.setHeader('Content-Type','text/html; charset=utf-8');
      if(url.pathname==='/before'){
        res.end('<script>new EventSource("/events").onmessage=()=>location.replace("/execution/#/projects")</script>');
        return;
      }
      if(url.pathname==='/return-to-legacy'){
        res.writeHead(302,{Location:target}).end();
        return;
      }
      if(url.searchParams.get('mantisLegacy')==='1'){
        if(++requests===1){
          // The original document receives its redirect while this request is pending.
          events.write('data: redirect\n\n');
          return;
        }
        if(followup&&requests===2){
          automaticRedirect=page.goto('/return-to-legacy').then(()=>null,error=>error);
          return;
        }
        res.end('<h1>Compatibility workspace</h1>');
        return;
      }
      res.end('<h1>Execution workspace</h1>');
    });
    server.listen(0,'127.0.0.1');
    await once(server,'listening');
    const context=await browser.newContext({baseURL:`http://127.0.0.1:${server.address().port}`});
    try{
      page=await context.newPage();
      await page.goto('/before',{waitUntil:'domcontentloaded'});
      await connected.promise;
      await openLegacyWorkspace(page,'#/settings');
      if(followup)expect(await automaticRedirect).toBeNull();
      await expect(page).toHaveURL(/\?mantisLegacy=1#\/settings$/);
      await expect(page.getByRole('heading',{name:'Compatibility workspace'})).toBeVisible();
      expect(requests).toBe(followup?3:2);
    }finally{
      await context.close();
      server.closeAllConnections();
      await new Promise(resolve=>server.close(resolve));
    }
  });
}
