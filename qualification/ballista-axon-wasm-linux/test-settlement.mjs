import assert from "node:assert/strict";
import test from "node:test";
import {observeSettlement} from "./observe-settlement.mjs";

test("a normal V1-shaped HTTP error is still a settled handler return",async ()=>{
  const events=[];
  const response=new Response('{"outcome":{"Err":"fixture"}}',{status:200,headers:{"Content-Type":"application/json"}});
  const result=await observeSettlement(async()=>response,async(...event)=>events.push(event));
  assert.equal(result,response);
  assert.equal(response.bodyUsed,false);
  assert.deepEqual(events,[["leaf-terminal",{settlement:"normal_return",status:200,advertised_body:"json"}]]);
});

test("non-JSON response settles without reading its body",async ()=>{
  const events=[];
  const response=new Response("not JSON",{status:502,headers:{"Content-Type":"text/plain"}});
  const result=await observeSettlement(async()=>response,async(...event)=>events.push(event));
  assert.equal(result,response);
  assert.equal(response.bodyUsed,false);
  assert.deepEqual(events,[["leaf-terminal",{settlement:"normal_return",status:502,advertised_body:"non_json"}]]);
});

test("a thrown handler is observed separately and the original error still propagates",async ()=>{
  const events=[];
  const error=new TypeError("synthetic");
  await assert.rejects(observeSettlement(async()=>{throw error},async(...event)=>events.push(event)), err=>err===error);
  assert.deepEqual(events,[["leaf-terminal",{settlement:"exception",error_name:"TypeError"}]]);
});

test("a non-Response return is observed but is not reported as HTTP success",async ()=>{
  const events=[];
  await observeSettlement(async()=>undefined,async(...event)=>events.push(event));
  assert.deepEqual(events,[["leaf-terminal",{settlement:"other_return",value_type:"undefined"}]]);
});
