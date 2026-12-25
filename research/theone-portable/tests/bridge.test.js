import {test} from 'node:test'
import assert from 'node:assert/strict'
import {mkdtempSync,rmSync} from 'node:fs'
import {tmpdir} from 'node:os'
import {join} from 'node:path'
import {Bridge} from '../bridge.js'
import {parseCard} from '../src/topic-memory.js'
import {redactRoutingText,settleUnclear} from '../src/routing-policy.js'
const seed=(id,title,summary=title)=>({id,title,summary,entities:[title],keywords:[],lastState:''})
const AB=[seed('a','行程','预算 1700'),seed('b','代码','代码 P-123')]
function setup(t,opts={}){
 const dir=mkdtempSync(join(tmpdir(),'portable-')),seen=[],live=new Set()
 const config={dir,scope:['org','alice','dm'],select:c=>({name:'exec-'+c.id,async run(req){seen.push(req);return 'answer '+req.text}}),...opts}
 const open=(overrides={})=>{let a=new Bridge({...config,...overrides});live.add(a);return a}
 const app=open();app.store.seed(AB)
 t.after(()=>{for(const a of live)a.close();rmSync(dir,{recursive:true,force:true})})
 return {app,open,seen,restart(){live.delete(app);app.close();return open()}}
}
test('different backends only receive their own turns, including after restart',async t=>{
 const {app,seen,restart}=setup(t)
 const x=await app.receive({id:'1',text:'行程先去北京'})
 const y=await app.receive({id:'2',text:'代码用 Go'})
 const z=await restart().receive({id:'3',text:'回到行程'})
 assert.notEqual(x.agent,y.agent);assert.equal(z.thread,x.thread);assert.equal(seen[1].history.length,0)
 assert.deepEqual(seen[2].history.map(x=>x.text),['行程先去北京','answer 行程先去北京'])
})
test('aside then resume, late background completion does not own focus',async t=>{
 const {app}=setup(t)
 await app.receive({id:'1',text:'代码'})
 const aside=await app.receive({id:'2',text:'18×7'})
 assert.notEqual(aside.topic,'b')
 app.refs.record({id:'bg',sessionId:'other',topicId:'a',source:'background',kind:'reply',sources:[]})
 const r=await app.receive({id:'3',text:'继续'})
 assert.equal(r.topic,'b');assert.equal(r.reason,'temporary-return')
})
test('explicit reply beats focus, unknown reply fails closed',async t=>{
 const {app,seen}=setup(t)
 await app.receive({id:'1',text:'行程'});await app.receive({id:'2',text:'代码'})
 assert.equal((await app.receive({id:'3',text:'继续',replyTo:'r/1'})).topic,'a')
 assert.equal((await app.receive({id:'4',text:'继续',replyTo:'foreign'})).status,'clarify')
 assert.equal(seen.length,3)
})
test('two outstanding approvals cannot be resolved by a bare yes',async t=>{
 const {app,seen}=setup(t)
 for(const topicId of ['a','b'])app.refs.record({id:'wait-'+topicId,sessionId:'inbox',topicId,source:'foreground',kind:'approval',sources:[]})
 assert.equal((await app.receive({id:'1',text:'好的'})).status,'clarify')
 assert.equal(seen.length,0)
})
test('a single pending approval routes but never grants tools',async t=>{
 const {app,seen}=setup(t)
 app.refs.record({id:'wait',sessionId:'inbox',topicId:'b',source:'foreground',kind:'approval',sources:[]})
 assert.equal((await app.receive({id:'1',text:'继续'})).topic,'b')
 assert.deepEqual(seen[0].tools,[]); assert.ok(!('approved' in seen[0]))
})
test('same id delivered twice to one instance dispatches once',async t=>{
 const {app,seen}=setup(t)
 const f=()=>app.receive({id:'1',text:'行程'})
 assert.deepEqual((await Promise.all([f(),f()])).map(x=>x.status),['done','duplicate'])
 assert.equal(seen.length,1)
})
test('user and room separation before retrieval',async t=>{
 const {app,open}=setup(t)
 await app.receive({id:'1',text:'行程'})
 for(const scope of [['org','bob','dm'],['org','alice','room'],['new','alice','dm']]){
  const other=open({scope})
  assert.deepEqual(other.store.contexts(),[]);assert.equal(other.store.route('1'),undefined)
  assert.equal((await other.receive({id:'1',text:'好',replyTo:'r/1'})).status,'clarify')
 }
})
test('counterexample: gatewayKey alone leaves a global catalog and global message IDs',async t=>{
 const {app}=setup(t)
 const s=app.store
 s.plan('1','device-a','owner-A',{action:'MOUNT',contextId:'a',reason:'test'})
 assert.equal(s.current('owner-B'),undefined)
 assert.ok(s.contexts().some(c=>c.id==='a'))
 assert.equal(s.plan('1','device-b','owner-B',{action:'MOUNT',contextId:'b',reason:'test'}).decision.contextId,'a')
})
test('real DshRouter, mock JSON answers, clue conflict triggers second model call',async t=>{
 const calls=[]
 const {app}=setup(t,{complete:async x=>{calls.push(x);return {action:'EXISTING',contextId:x.think?'a':'b',reason:'fixture'}}})
 const r=await app.receive({id:'1',text:'1700 那笔，a@example.com'})
 assert.equal(r.topic,'a');assert.equal(r.rechecked,true)
 assert.deepEqual(calls.map(x=>x.think),[false,true]);assert.equal(calls[1].payload.recheck.contextId,'a')
 assert.ok(!calls[0].payload.text.includes('a@example.com'))
})
test('unknown model ID rejected before calling any agent',async t=>{
 const {app,seen}=setup(t,{complete:async()=>({action:'EXISTING',contextId:'missing',reason:'fixture'})})
 await assert.rejects(app.receive({id:'1',text:'计划'}),/INVALID_DECISION/)
 assert.equal(seen.length,0)
})
test('card update supplies the new number while retaining previous value',async t=>{
 const {app,seen}=setup(t)
 for(const n of [1800,1950])app.store.applyCard('a',parseCard({summary:'预算',settled:['上限：'+n]},redactRoutingText),n)
 await app.receive({id:'1',text:'行程'})
 assert.match(seen[0].summary,/1950/);assert.equal(app.store.settled('a')[0].previous,'1800')
})
test('reference exports summary only, respects a private source',async t=>{
 const {app,seen}=setup(t)
 await app.receive({id:'1',text:'行程'})
 await app.receive({id:'2',text:'结合行程和代码'})
 assert.equal(seen.at(-1).refs[0].id,'b')
 app.store.setPrivate('b',true)
 await app.receive({id:'3',text:'结合行程和代码'})
 assert.deepEqual(seen.at(-1).refs,[])
})
test('catalog over 16 uses external search port and preserves active topic',async t=>{
 let count=0,session
 const {app}=setup(t,{search:async()=>{count++;return [session]}})
 app.store.seed(Array.from({length:25},(_,i)=>seed('z'+i,'主题'+i)))
 session=app.store.contexts().find(c=>c.id==='z9').workingSessionId
 const c=await app.catalog.candidates('uniqueTerm','b')
 assert.ok(count>0);assert.equal(c.length,16);assert.ok(c.some(x=>x.id==='z9'));assert.ok(c.some(x=>x.id==='b'))
})
test('port deliberately clarifies when upstream would auto-settle',async t=>{
 const {app,seen}=setup(t)
 assert.equal(settleUnclear({action:'CLARIFY',relatedIds:['a','b'],reason:'test'},'行程和代码',AB,'b').contextId,'b')
 assert.equal((await app.receive({id:'1',text:'行程和代码'})).status,'clarify')
 assert.equal(seen.length,0)
})
test('manual correction retracts a dependent card and invalidates the old reply without rerunning tools',async t=>{
 const {app,seen}=setup(t)
 await app.receive({id:'1',text:'行程'})
 const s=app.store,src=s.learningJournal.source('1','a')
 s.withLearning([src],()=>s.applyCard('a',{summary:'临时错误',settled:['单号：P-123'],entities:[],aliases:[],open:[]}))
 assert.equal(s.settled('a').length,1)
 await app.correct('1','b')
 assert.equal(s.settled('a').length,0)
 assert.equal(s.current('main'),'b')
 assert.equal(app.history('a').length,0)
 assert.equal((await app.receive({id:'2',text:'继续',replyTo:'r/1'})).status,'clarify')
 assert.equal(seen.length,1)
})
test('a different backend can continue via selected history without inheriting a remote thread',async t=>{
 let backend='A'
 const seen=[]
 const {app}=setup(t,{select:()=>({name:backend,async run(r){seen.push(r);return 'ok'}})})
 await app.receive({id:'1',text:'代码'})
 backend='B'
 await app.receive({id:'2',text:'继续'})
 assert.notEqual(seen[0].thread,seen[1].thread)
 assert.equal(seen[1].topic,seen[0].topic)
 assert.deepEqual(seen[1].history.map(x=>x.text),['代码','ok'])
})
test('modelJson card generation accepts a generic structured completion',async t=>{
 const {modelPort}=await import('../bridge.js')
 const {modelJson}=await import('../src/model-json.js')
 const {CARD_PROMPT,cardPayload}=await import('../src/topic-memory.js')
 const payload=cardPayload(AB[0],[{speaker:'user',text:'预算 1700'}])
 const v=await modelJson(modelPort(async()=>({summary:'行程',settled:['上限：1700']})),{provider:'port',model:'json'},CARD_PROMPT,payload)
 assert.equal(parseCard(v,redactRoutingText).settled[0],'上限：1700')
})
