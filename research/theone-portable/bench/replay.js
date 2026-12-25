import { Bridge } from '../bridge.js'
import { answerJson } from '../src/llm-router.js'
import {readFileSync,mkdtempSync,rmSync} from 'node:fs'
import {tmpdir} from 'node:os'
import {join} from 'node:path'

const input=JSON.parse(readFileSync(new URL('./scenarios.json',import.meta.url))).cases
export const scenarios=input.map(({id,group,actor,channel,message})=>({id,group,actor,channel,message}))

// Fixtures exercise routing only. No side effects, no worker-generated hints.
export async function replay(infer,{timeoutMs=30000,serial=false}={}) {
 const dir=mkdtempSync(join(tmpdir(),'routing-bench-'))
 async function groupRun(group){
  const anchors=new Map(),clients=new Map(),rows=[]
  let row
  const complete=infer&&async function({system,payload,think,signal}){
    const rec={recheck:!!think}
    row.calls.push(rec)
    const result=await infer({system,payload,signal})
    const {input,output,serviceMs}=result
    if(![input,output,serviceMs].every(n=>Number.isFinite(n)&&n>=0))throw Error('missing usage')
    Object.assign(rec,{input,output,serviceMs})
    const value=JSON.parse(answerJson(result.text))
    rec.action=value.action
    rec.pick=anchors.get(value.contextId)??null
    return value
  }
  function open(actor,channel) {
    const scope=[group,actor,channel==='群聊'?'room':'dm'],key=JSON.stringify(scope)
    if(channel==='换端'){clients.get(key)?.close();clients.delete(key)}
    if(!clients.has(key))clients.set(key,new Bridge({dir,scope,complete,timeoutMs,
      select:()=>({name:'echo',run:async req=>{
        row.references=req.refs.map(ref=>anchors.get(ref.id))
        return '收到。'
      }})}))
    return clients.get(key)
  }
  try {
   for(const {id,actor,channel,message} of scenarios.filter(c=>c.group===group)){
    row={id,group,calls:[],references:[]}
    rows.push(row)
    if(channel==='后台事件'){
      const b=open('甲','单聊'), before=b.store.current('main')
      b.store.seed([{id:'books',title:'图书清单',summary:'后台整理图书清单，已完成。',entities:['图书清单'],keywords:[],lastState:'完成'}])
      b.refs.record({id:'books-done',sessionId:'books',topicId:'books',kind:'reply',source:'background',sources:[]})
      row.outcome='event';row.focusUnchanged=!!before&&b.store.current('main')===before
      continue
    }
    const b=open(actor,channel),start=performance.now()
    try{
      const result=await b.receive({id:String(id),text:message})
      if(result.status==='clarify')row.outcome='clarify'
      else if(result.status==='done'){
       const {decision}=b.store.route(String(id))
       row.outcome=decision.action==='CREATE'?decision.aside||decision.reason==='aside'?'aside':'new':'existing'
       if(!anchors.has(result.topic))anchors.set(result.topic,id)
       row.anchor=anchors.get(result.topic)
       row.focus=anchors.get(b.store.current('main'))??null
      }else throw Error('unexpected status')
    }catch(e){row.error=e.code??'failed';row.outcome='error'}
    row.wallMs=+(performance.now()-start).toFixed(2)
   }
   return rows
  } finally {for(const client of clients.values())client.close()}
 }
 try {
   const groups=['A','B','C','D','E']
   if(!serial)return (await Promise.all(groups.map(groupRun))).flat()
   const rows=[]
   for(const group of groups)rows.push(...await groupRun(group))
   return rows
 }
 finally{rmSync(dir,{recursive:true,force:true})}
}
