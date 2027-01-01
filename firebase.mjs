import { initializeApp, getApps } from 'https://www.gstatic.com/firebasejs/11.10.0/firebase-app.js';
import { getAuth, signInWithEmailAndPassword, signOut, onAuthStateChanged } from 'https://www.gstatic.com/firebasejs/11.10.0/firebase-auth.js';
import { getFirestore, collection, doc, getDocFromServer, getDocsFromServer, query, where, onSnapshot, setDoc, deleteDoc, updateDoc, runTransaction } from 'https://www.gstatic.com/firebasejs/11.10.0/firebase-firestore.js';
function start(C){const appName='sebnem-shared';const app=getApps().find(a=>a.name===appName)||initializeApp(C.firebase,appName);return {db:getFirestore(app),auth:getAuth(app)}}
const records=s=>s.docs.map(d=>({...d.data(),id:d.id}));
const branchRef=(db,b,t)=>collection(db,'branches',b,t);
const publicDoc=(db,b)=>doc(db,'branches',b,'settings','public');
const revisionDoc=(db,b)=>doc(db,'branches',b,'settings','catalog-v6');
const markerDoc=(db,b)=>doc(db,'branches',b,'settings','catalog-v5');
export async function connectMenu(C){
 const {db}=start(C),p=query(branchRef(db,C.branch,'products'),where('published','==',true)),c=query(branchRef(db,C.branch,'categories'),where('visible','==',true)),s=publicDoc(db,C.branch);
 return {watch(cb,err){const data={};let count=new Set();const emit=(key,value)=>{data[key]=value;count.add(key);if(count.size===4)cb(data)};return [onSnapshot(revisionDoc(db,C.branch),x=>emit('revision',x.exists()),err),onSnapshot(p,x=>emit('products',records(x)),err),onSnapshot(c,x=>emit('categories',records(x)),err),onSnapshot(s,x=>emit('settings',x.data()||{}),err)]},async refresh(){const [pp,cc,ss,rev]=await Promise.all([getDocsFromServer(p),getDocsFromServer(c),getDocFromServer(s),getDocFromServer(revisionDoc(db,C.branch))]);return {products:records(pp),categories:records(cc),settings:ss.data()||{},revision:rev.exists()}}};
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

async function migrateBranch(db,C,S,progress){
 if(!['merkez','avm'].includes(C.branch))throw Error('Şube uyuşmuyor.');
 const b=C.branch,marker=revisionDoc(db,b);
 if((await getDocFromServer(marker)).exists())return false;
 const entries=[...S.categories.map(x=>({type:'categories',x})),...S.products.map(x=>({type:'products',x}))];
 let done=0;
 for(let i=0;i<entries.length;i+=4){
   const group=entries.slice(i,i+4);
   await runTransaction(db,async tx=>{
     if((await tx.get(marker)).exists())return;
     const refs=group.map(({type,x})=>doc(db,'branches',b,type,x.id));
     const snapshots=await Promise.all(refs.map(r=>tx.get(r)));
     for(let j=0;j<group.length;j++){
       const {type,x}=group[j],old=snapshots[j];
       if(!old.exists()){tx.set(refs[j],x);continue}
       const prev=old.data();
       if(type==='categories'){
         // Keep custom category visibility and order, refresh known photo if supplied.
         tx.set(refs[j],{...prev,id:x.id,photo:x.photo?.startsWith('assets/photos/merkez-')?x.photo:prev.photo||x.photo||''});continue;
       }
       if(!x.published){
         // Preserve any non-placeholder price already entered by the owner.
         if(prev.price===100||prev.price===null)tx.set(refs[j],{...prev,price:null,published:false});
         continue;
       }
       // Real menu prices and correct units replace the initial 100 TL catalog.
       tx.set(refs[j],{...x,available:typeof prev.available==='boolean'?prev.available:x.available,
         ingredients:prev.ingredients||x.ingredients,allergens:prev.allergens||x.allergens,
         calories:prev.calories??x.calories,review:typeof prev.review==='boolean'?prev.review:x.review,
         photo:x.photo||prev.photo||''});
     }
   });
   done+=group.length;progress?.(b,done,entries.length);
 }
 await runTransaction(db,async tx=>{
   const [rev,legacy,settings]=await Promise.all([tx.get(marker),tx.get(markerDoc(db,b)),tx.get(publicDoc(db,b))]);
   if(rev.exists())return;
   if(!legacy.exists())tx.set(markerDoc(db,b),{version:5});
   if(!settings.exists())tx.set(publicDoc(db,b),{whatsapp:C.initialWhatsapp||''});
   tx.set(marker,{version:6});
 });
 return true;
}

export function connectAdmin(C){
 const {db,auth}=start(C);
 return {watchUser(cb,err){return onAuthStateChanged(auth,async u=>{try{if(!u)return cb(null);const d=await getDocFromServer(doc(db,'users',u.uid));if(!d.exists())return cb({user:u,role:null});cb({user:u,...d.data()})}catch(e){err(e)}})},login(e,p){return signInWithEmailAndPassword(auth,e,p)},logout(){return signOut(auth)},watch(b,cb,err){let data={},count=new Set();const emit=(k,v)=>{data[k]=v;count.add(k);if(count.size===4)cb(data)};return [onSnapshot(revisionDoc(db,b),x=>emit('revision',x.exists()),err),onSnapshot(branchRef(db,b,'products'),x=>emit('products',records(x)),err),onSnapshot(branchRef(db,b,'categories'),x=>emit('categories',records(x)),err),onSnapshot(publicDoc(db,b),x=>emit('settings',x.data()||{}),err)]},async save(b,t,id,data){if(b!==C.branch)throw Error("Şube uyuşmuyor.");return setDoc(doc(db,'branches',b,t,id),data)},async remove(b,t,id){if(b!==C.branch)throw Error("Şube uyuşmuyor.");return deleteDoc(doc(db,'branches',b,t,id))},async status(b,id,available){if(b!==C.branch)throw Error("Şube uyuşmuyor.");return updateDoc(doc(db,'branches',b,'products',id),{available})},async initialize(S,progress){await migrateBranch(db,C,S,progress)}};
}
