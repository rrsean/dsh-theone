import {test} from 'node:test'
import assert from 'node:assert/strict'
import {distribution,score,summarize} from '../bench/grade.js'
import {scenarios,replay} from '../bench/replay.js'

test('five groups, no labels in requests, no simulated user event for background',async()=>{
 const seen=[]
 const rows=await replay(async({system,payload})=>{
   assert.equal(Object.hasOwn(payload,'expected'),false)
   assert.ok(system.length>500)
   seen.push(payload)
   return {text:JSON.stringify({action:'CREATE',title:payload.text.slice(0,60),reason:'test'}),input:100,output:20,serviceMs:33}
 })
 const totals=summarize(rows)
 assert.deepEqual(totals.errors,[])
 assert.equal(totals.userTurns,24)
 assert.equal(totals.modelTurns,24)
 assert.equal(totals.routed.n,17)
 assert.equal(totals.returns.n,9)
 assert.equal(totals.tokensPerModelTurn.total,seen.length*120)
 assert.equal(totals.rechecks,24)
 assert.equal(totals.serviceMs.p50,66)
 const question=id=>scenarios.find(x=>x.id===id).message
 assert.equal(seen.some(x=>x.text===question(18)),false)
 assert.equal(seen.find(x=>x.text===question(19)).attention.background[0].topicId,'books')
 assert.ok(rows.find(x=>x.id===18).focusUnchanged)
 assert.ok(seen.filter(x=>x.text.includes('@')).every(x=>!JSON.stringify(x).includes('松塔-724')))
 assert.ok(seen.find(x=>x.text===question(8)).recent.length)
})
test('an independent topic, omitted reference or a bad anchor cannot pass by accident',()=>{
 assert.equal(score({id:5,outcome:'new'}),false)
 assert.equal(score({id:10,outcome:'new',references:[]}),false)
 assert.equal(score({id:10,outcome:'new',references:[9]}),true)
 assert.equal(score({id:11,outcome:'existing',anchor:9}),false)
 assert.equal(score({id:14,outcome:'clarify'}),true)
 assert.equal(score({id:23,outcome:'new'}),null)
 assert.equal(score({id:25,outcome:'existing',anchor:22,error:'failed'}),false)
})
test('nearest rank and missing receipts',()=>{
 assert.equal(distribution([100,1,2,3]).p95,100)
 assert.equal(distribution([100,1,2,3]).p50,2)
 assert.throws(()=>distribution([undefined]))
 assert.equal(distribution([]),null)
})
test('offline scenarios reset and always retain ungraded inputs',async()=>{
 const rows=await replay(null,{serial:true})
 assert.equal(rows.length,25)
 assert.equal(summarize(rows).calls,0)
 assert.equal(summarize(rows).routed.n,17)
 assert.equal(rows.filter(x=>x.error).length,0)
})
test('absent telemetry suppresses aggregate cost estimates',()=>{
 const m=summarize([{id:1,error:'timeout',calls:[{recheck:false}]}])
 assert.equal(m.missingReceipts,1)
 assert.equal(m.tokensPerModelTurn,null)
 assert.equal(m.serviceMs,null)
 assert.deepEqual(m.routed,{pass:0,n:1})
})
