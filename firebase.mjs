import { initializeApp, getApps } from 'https://www.gstatic.com/firebasejs/11.10.0/firebase-app.js';
import { getAuth, signInWithEmailAndPassword, signOut, onAuthStateChanged } from 'https://www.gstatic.com/firebasejs/11.10.0/firebase-auth.js';
import { getFirestore, collection, doc, getDocFromServer, getDocsFromServer, query, where, onSnapshot, setDoc, deleteDoc, updateDoc, runTransaction } from 'https://www.gstatic.com/firebasejs/11.10.0/firebase-firestore.js';
function start(C){const appName='sebnem-'+C.branch;const app=getApps().find(a=>a.name===appName)||initializeApp(C.firebase,appName);return {db:getFirestore(app),auth:getAuth(app)}}
const records=s=>s.docs.map(d=>({...d.data(),id:d.id}));
const branchRef=(db,b,t)=>collection(db,'branches',b,t);
const publicDoc=(db,b)=>doc(db,'branches',b,'settings','public');
const markerDoc=(db,b)=>doc(db,'branches',b,'settings','catalog-v5');
export async function connectMenu(C){
 const {db}=start(C),p=query(branchRef(db,C.branch,'products'),where('published','==',true)),c=query(branchRef(db,C.branch,'categories'),where('visible','==',true)),s=publicDoc(db,C.branch);
 return {watch(cb,err){const data={};let count=new Set();const emit=(key,value)=>{data[key]=value;count.add(key);if(count.size===3)cb(data)};return [onSnapshot(p,x=>emit('products',records(x)),err),onSnapshot(c,x=>emit('categories',records(x)),err),onSnapshot(s,x=>emit('settings',x.data()||{}),err)]},async refresh(){const [pp,cc,ss]=await Promise.all([getDocsFromServer(p),getDocsFromServer(c),getDocFromServer(s)]);return {products:records(pp),categories:records(cc),settings:ss.data()||{}}}};
}
// Small atomic groups avoid the Firestore security-rule access-call ceiling.
// Existing records are never replaced by default prices, photos or availability.
async function initializeCatalog(db,C,b,S,progress){
 const marker=markerDoc(db,b);
 if((await getDocFromServer(marker)).exists())return false;
 const entries=[...S.categories.map(x=>({type:'categories',x})),...S.products.map(x=>({type:'products',x})),{type:'settings',x:{id:'public',whatsapp:C.initialWhatsapp||''}}];
 const chunks=[];for(let i=0;i<entries.length;i+=4)chunks.push(entries.slice(i,i+4));
 let done=0;
 for(let i=0;i<chunks.length;i+=4)await Promise.all(chunks.slice(i,i+4).map(async group=>{
   await runTransaction(db,async tx=>{
     const mark=await tx.get(marker);if(mark.exists())return;
     const refs=group.map(({type,x})=>doc(db,'branches',b,type,x.id));
     const snapshots=await Promise.all(refs.map(r=>tx.get(r)));
     for(let j=0;j<group.length;j++){
       const {type,x}=group[j],old=snapshots[j];
       if(!old.exists()){tx.set(refs[j],type==='settings'?{whatsapp:x.whatsapp}:x);continue}
       if(type!=='products')continue;
       const p=old.data();
       if(!p.published){let next={...p,id:x.id,categoryId:p.categoryId||x.categoryId,price:typeof p.price==='number'&&p.price>0?p.price:x.price,published:true};
         if(x.review&&p.review&&/fındık/i.test(p.ingredients||'')&&!/fındık/i.test(p.allergens||''))next.allergens=(p.allergens||'')+', fındık (içindekiler listesine göre). Alerjen bilgisi işletme tarafından teyit edilmelidir.';
         tx.set(refs[j],next)}
     }
   });done+=group.length;progress?.(b,done,entries.length)
 }));
 await runTransaction(db,async tx=>{if(!(await tx.get(marker)).exists())tx.set(marker,{version:5})});
 return true;
}
export function connectAdmin(C){
 const {db,auth}=start(C);
 return {watchUser(cb,err){return onAuthStateChanged(auth,async u=>{try{if(!u)return cb(null);const d=await getDocFromServer(doc(db,'users',u.uid));if(!d.exists())return cb({user:u,role:null});cb({user:u,...d.data()})}catch(e){err(e)}})},login(e,p){return signInWithEmailAndPassword(auth,e,p)},logout(){return signOut(auth)},watch(b,cb,err){let data={},count=new Set();const emit=(k,v)=>{data[k]=v;count.add(k);if(count.size===3)cb(data)};return [onSnapshot(branchRef(db,b,'products'),x=>emit('products',records(x)),err),onSnapshot(branchRef(db,b,'categories'),x=>emit('categories',records(x)),err),onSnapshot(publicDoc(db,b),x=>emit('settings',x.data()||{}),err)]},async save(b,t,id,data){return setDoc(doc(db,'branches',b,t,id),data)},async remove(b,t,id){return deleteDoc(doc(db,'branches',b,t,id))},async status(b,id,available){return updateDoc(doc(db,'branches',b,'products',id),{available})},async initialize(S,progress){for(const b of [C.branch,C.branch==='merkez'?'avm':'merkez'])await initializeCatalog(db,C,b,S,progress)}};
}
