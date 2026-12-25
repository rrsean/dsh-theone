// Offline porting experiment. One trusted scope per SQLite file. No tools, credentials or network.
import { ContextStore } from './src/store.js'
import { RoutingBindings } from './src/routing-bindings.js'
import { HistoryCatalog } from './src/history-catalog.js'
import { DshRouter } from './src/llm-router.js'
import { resolveContext } from './src/router.js'
import { routingEvidence,secondLook } from './src/routing-evidence.js'
import { continuesCurrent,resumesWork,newIndependentTopic,redactRoutingText } from './src/routing-policy.js'
import { temporaryArithmetic } from './src/routing-shadow.js'
import { routingSummary } from './src/topic-memory.js'
import { mayShare } from './src/linkage.js'
import { createHash } from 'node:crypto'
import { DatabaseSync } from 'node:sqlite'
import { join } from 'node:path'
import { mkdirSync } from 'node:fs'

// Adapt a single tool-free structured completion to the two operations DshRouter calls.
export function modelPort(complete) {
  return {
    async resolveModelInfo(){return {reasoning:{efforts:[{id:'off'}]}}},
    async prepareCall(config){return {config,async *stream({system,messages,signal}){
      const result=await complete({system,payload:JSON.parse(messages[0].content[0].text),
        think:config.reasoningEffort!=='off',signal})
      signal.throwIfAborted()
      yield {type:'text-delta',text:JSON.stringify(result)}
      yield {type:'finish',reason:{kind:'stop'}}
    }}}
  }
}

export class Bridge {
  #tail=Promise.resolve()
  constructor({dir,scope,complete,select,timeoutMs=30000,search=async()=>[]}){
    if(!Array.isArray(scope)||scope.length!==3||scope.some(s=>typeof s!=='string'||!s.trim()))throw Error('trusted [tenant,user,space] required')
    mkdirSync(dir,{recursive:true})
    const path=join(dir,createHash('sha256').update(JSON.stringify(scope)).digest('hex')+'.sqlite')
    this.store=new ContextStore(path)
    this.refs=new RoutingBindings(path,'main',sources=>this.store.learningJournal.valid(sources))
    this.db=new DatabaseSync(path)
    this.db.exec('CREATE TABLE IF NOT EXISTS transcript(n INTEGER PRIMARY KEY,msg TEXT UNIQUE,topic TEXT,question TEXT,answer TEXT)')
    this.catalog=new HistoryCatalog({sessionQuery:{async searchSessions({query,limit},{signal}){
      const ids=await search(query,limit,signal)
      return {items:ids.slice(0,limit).map(id=>({header:{id}}))}
    }}},this.store,()=>{throw Error('catalog scanning disabled')})
    this.select=select
    if(complete)this.router=new DshRouter(modelPort(complete),()=>({provider:'port',model:'json'}),timeoutMs)
  }
  close(){this.db.close();this.refs.close();this.store.close()}
  history(id){
    return this.db.prepare('SELECT question,answer FROM transcript WHERE topic=? ORDER BY n DESC LIMIT 6').all(id)
      .reverse().flatMap(t=>[{role:'user',text:t.question},{role:'assistant',text:t.answer}])
  }
  // Remove a misrouted exchange from the portable replay. Do not dispatch or copy an incorrect answer.
  correct(id,target){
    const work=this.#tail.then(()=>{
      if(!this.store.contexts().some(c=>c.id===target))throw Error('unknown target')
      const old=this.store.route(id)
      if(!old||old.status!=='completed'||old.decision.contextId===target)throw Error('invalid correction')
      this.store.moveRoute(id,'main',{action:'SWAP',contextId:target,reason:'manual correction'})
      this.db.prepare('DELETE FROM transcript WHERE msg=?').run(id)
    })
    this.#tail=work.catch(()=>{})
    return work
  }
  receive(event){
    const run=this.#tail.then(()=>this.#turn(event))
    this.#tail=run.catch(()=>{})
    return run
  }
  async #turn({id,text,replyTo,signal}){
    if(!id||typeof id!=='string'||!text?.trim())throw Error('id and text required')
    const s=this.store, previous=s.route(id)
    if(previous)return {status:'duplicate',prior:previous.status,topic:previous.decision.contextId}
    const all=s.contexts().map(c=>({...c,summary:routingSummary(c.summary,s.settled(c.id),s.openItems(c.id))}))
    const topics=new Set(all.map(c=>c.id)), currentId=s.current('main')
    const explicit=replyTo!==undefined?this.refs.resolve({replyTo},topics):{status:'none'}
    if(explicit.status==='rejected')return {status:'clarify',reason:explicit.reason}
    const short=continuesCurrent(text)||resumesWork(text)
    const follow=short?this.refs.continuation(topics,currentId,resumesWork(text)):{status:'none'}
    const pick=(contextId,reason)=>({action:contextId===currentId?'KEEP':currentId?'SWAP':'MOUNT',contextId,reason})
    let decision,temporary,rechecked=false
    if(explicit.topicId)decision=pick(explicit.topicId,'reply')
    else if(temporaryArithmetic(text)){
      temporary=this.refs.temporaryReturn(topics,currentId)
      decision=newIndependentTopic(text,all,'aside')
    }else if(follow.status==='conflict')return {status:'clarify',reason:'conflicting-attention'}
    else if(follow.topicId)decision=pick(follow.topicId,follow.kind)
    else if(short&&currentId)decision=pick(currentId,'continuation')
    else {
      const contexts=await this.catalog.candidates(text,currentId,signal,{contexts:all})
      if(!this.router)decision=resolveContext(text,contexts,currentId)
      else{
        const recent=this.db.prepare('SELECT question,answer FROM transcript ORDER BY n DESC LIMIT 6').all().reverse()
          .flatMap(t=>[{role:'user',text:t.question},{role:'assistant',text:t.answer}])
        const input={text,contexts,currentId,recent,attention:this.refs.attention(topics)}
        decision=(await this.router.decide(input,signal)).decision
        const evidence=routingEvidence(text,all.map(c=>({id:c.id,texts:[c.title,c.summary,...this.history(c.id).map(t=>t.text)]})))
        const recheck=secondLook(decision,evidence.filter(e=>contexts.some(c=>c.id===e.contextId)))
        if(recheck&&(!decision.aside||recheck.contextId)){
          rechecked=true
          decision=(await this.router.decide({...input,recheck},signal,undefined,{think:true})).decision
        }
      }
    }
    if(decision.action==='CLARIFY'||decision.needsTargetConfirmation)return {status:'clarify',reason:decision.reason}
    if(decision.aside&&currentId)temporary=this.refs.temporaryReturn(topics,currentId)
    signal?.throwIfAborted()
    const route=s.plan(id,'inbox','main',decision,!temporary)
    const topic=route.decision.contextId
    const ctx=s.contexts().find(c=>c.id===topic)
    s.claim(id)
    try{
      const agent=this.select(ctx)
      // An opaque worker session is not an agent ID. Prefix with the backend ID.
      const thread=agent.name+'/'+ctx.workingSessionId
      const refs=(decision.relatedIds??[]).filter(k=>!mayShare(s,'auto',k,topic))
        .map(k=>({id:k,summary:all.find(c=>c.id===k).summary}))
      const answer=await agent.run({id,thread,topic,text,history:this.history(topic),
        summary:routingSummary(ctx.summary,s.settled(topic),s.openItems(topic)),refs,tools:[]},signal)
      if(typeof answer!=='string')throw Error('expected text')
      this.db.prepare('INSERT INTO transcript(msg,topic,question,answer) VALUES (?,?,?,?)').run(id,topic,text,answer)
      s.recordRouteDetail(id,redactRoutingText(text).slice(0,300),{rechecked})
      s.finish(id,'completed')
      this.refs.record({sessionId:'inbox',topicId:topic,id:'r/'+id,source:'foreground',kind:'reply',
        sources:[s.learningJournal.source(id,topic)],temporary})
      return {status:'done',topic,title:ctx.title,thread,agent:agent.name,answer,reason:decision.reason,rechecked}
    }catch(e){s.finish(id,'failed');throw e}
  }
}
