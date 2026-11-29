import { test, expect } from 'bun:test';
import { mkdtempSync, readFileSync, existsSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { boardBindingReceipt } from './shared/board-binding.ts';
test('only a server-owned native-session receipt is published; cleanup removes only its own instance',()=>{
 const home=mkdtempSync(join(tmpdir(),'binding-test-'));
 try {
  const sid='4c155022-7b21-4e60-9a10-0a1550000023', instance='instance-original';
  const p=join(home,'.claude-peers','bindings',sid,instance+'.json');
  boardBindingReceipt(undefined,instance,'peer-test',home);expect(existsSync(p)).toBe(false);
  boardBindingReceipt(sid,instance,'peer-test',home);const receipt=JSON.parse(readFileSync(p,'utf8'));
  expect(receipt).toEqual({version:1,session_id:sid,peer_id:'peer-test',peer_instance:instance,producer:'claude-peers/server'});
  boardBindingReceipt(sid,'instance-another','peer-another',home);
  boardBindingReceipt(sid,instance,null,home);expect(existsSync(p)).toBe(false);
  expect(existsSync(join(home,'.claude-peers','bindings',sid,'instance-another.json'))).toBe(true);
 } finally {rmSync(home,{recursive:true,force:true});}
});
