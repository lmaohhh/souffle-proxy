//! Bounded volatile coalescing/rate/worker ownership for the elected home owner.
//! No part of this ledger is a disk history or a new statistics surface.
use std::collections::{HashMap, VecDeque};
const HOUR: u64 = 3_600_000;
const DAY: u64 = 86_400_000;
const PENDING: usize = 256;
const ACTIVE: usize = 1024;
const RECENT: usize = 4096;

#[derive(Clone,Debug,PartialEq,Eq,serde::Serialize,serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Work { pub(crate) event: String, pub(crate) root: String, pub(crate) turn: String }
#[derive(Debug,PartialEq,Eq)]
pub(crate) enum Offer { Queued, Duplicate, Busy, Capacity }
#[derive(Clone,Default)]
pub(crate) struct Claims {
    queue: VecDeque<Work>,
    active: HashMap<String,Work>,
    running: std::collections::HashSet<String>,
    recent: VecDeque<(Work,u64)>,
    rates: HashMap<String,VecDeque<u64>>,
    lineage: HashMap<String,(String,u64)>,
}
impl Claims {
    fn prune(&mut self, now:u64) {
        self.recent.retain(|(_,when)| now.saturating_sub(*when)<DAY);
        self.rates.retain(|_,claims| {
            claims.retain(|when| now.saturating_sub(*when)<HOUR);
            !claims.is_empty()
        });
    }
    fn valid(work:&Work)->bool { [&work.event,&work.root,&work.turn].iter().all(|v| !v.is_empty() && v.len()<=512) }
    pub(crate) fn origin(&self,source:&str)->String {self.lineage.get(source).map_or_else(||source.to_owned(),|p|p.0.clone())}
    pub(crate) fn link_destination(&mut self,source:&str,destination:&str,now:u64)->Result<(),&'static str>{
        if source.is_empty() || destination.is_empty() || source.len()>512 || destination.len()>512 || source==destination {return Err("invalid recovery lineage");}
        let origin=self.origin(source);
        if origin==destination {return Err("cyclic recovery lineage");}
        if let Some((old,_))=self.lineage.get(destination){return if old==&origin {Ok(())}else{Err("conflicting recovery lineage")};}
        if self.lineage.len()>=RECENT {return Err("live recovery lineage capacity");}
        self.lineage.insert(destination.to_owned(),(origin,now));Ok(())
    }
    pub(crate) fn restore_origin(&mut self,source:&str,origin:&str,now:u64)->Result<(),&'static str>{
        if source==origin {return Ok(());} self.link_destination(origin,source,now)
    }
    pub(crate) fn offer(&mut self, work: Work, now: u64) -> Offer {
        self.prune(now);
        if !Self::valid(&work) { return Offer::Capacity; }
        if self.active.contains_key(&work.event) || self.recent.iter().any(|(past,_)| past.event==work.event || (past.root==work.root && past.turn==work.turn))
            || self.queue.iter().any(|pending| pending.event==work.event || (pending.root==work.root && pending.turn==work.turn)) {
            return Offer::Duplicate;
        }
        let origin=self.origin(&work.root);
        if self.active.values().any(|active| self.origin(&active.root)==origin) { return Offer::Busy; }
        if self.queue.len()>=PENDING || self.active.len()>=ACTIVE || self.recent.len()>=RECENT
            || (!self.rates.contains_key(&self.origin(&work.root)) && self.rates.len()>=RECENT) { return Offer::Capacity; }
        self.queue.push_back(work); Offer::Queued
    }
    pub(crate) fn begin(&mut self, now: u64) -> Option<Work> {
        self.prune(now);
        if self.running.len()>=4 || self.active.len()>=ACTIVE || self.recent.len()>=RECENT { return None; }
        for _ in 0..self.queue.len() {
            let work=self.queue.pop_front()?;
            let origin=self.origin(&work.root);
            let blocked=self.active.values().any(|active| self.origin(&active.root)==origin)
                || self.rates.get(&origin).is_some_and(|claims| claims.len()>=2)
                || (!self.rates.contains_key(&self.origin(&work.root)) && self.rates.len()>=RECENT);
            if blocked { self.queue.push_back(work); continue; }
            self.rates.entry(origin).or_default().push_back(now);
            self.recent.push_back((work.clone(),now));
            self.running.insert(work.event.clone());
            self.active.insert(work.event.clone(),work.clone());
            return Some(work);
        }
        None
    }
    pub(crate) fn resume(&mut self, event: &str)->bool {
        if self.running.len()>=4 || !self.active.contains_key(event) || self.running.contains(event) { return false; }
        self.running.insert(event.to_owned());true
    }
    pub(crate) fn release_worker(&mut self, event: &str) { self.running.remove(event); }
    pub(crate) fn finish(&mut self, event: &str) { self.release_worker(event); self.active.remove(event); }
    pub(crate) fn restore_at(&mut self, work: Work, claimed_ms:u64, now:u64) -> Result<(),&'static str> {
        self.prune(now);
        if !Self::valid(&work) || self.active.len()>=ACTIVE { return Err("active recovery ownership capacity"); }
        if let Some(old)=self.active.get(&work.event) {
            return if old==&work { Ok(()) } else { Err("conflicting active recovery ownership") };
        }
        if self.active.values().any(|active| self.origin(&active.root)==self.origin(&work.root)) { return Err("conflicting active root recovery"); }
        if now.saturating_sub(claimed_ms)<HOUR {
            if !self.rates.contains_key(&self.origin(&work.root)) && self.rates.len()>=RECENT { return Err("active recovery rate capacity"); }
            let rate=self.rates.entry(self.origin(&work.root)).or_default();
            // A third still-active claim is inconsistent, never replay authority.
            if rate.len()>=2 { return Err("conflicting active root recovery rate"); }
            rate.push_back(claimed_ms);
        }
        if !self.recent.iter().any(|(past,_)| past.event==work.event) {
            if self.recent.len()>=RECENT { return Err("active recovery dedupe capacity"); }
            // Restoration starts a new live-process dedupe lifetime, even when
            // the surviving claim is older than the current rate window.
            self.recent.push_back((work.clone(),now));
        }
        self.active.insert(work.event.clone(),work);
        Ok(())
    }
    #[cfg(test)]
    fn restore(&mut self, work:Work)->Result<(),&'static str> { self.restore_at(work,0,HOUR+1) }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn work(n:usize,root:usize)->Work { Work {event:format!("event-{n}"),root:format!("root-{root}"),turn:format!("turn-{n}")} }
    #[test]
    fn recovery_descendants_share_two_claim_origin_even_after_terminal_cleanup() {
        let mut claims=Claims::default();let original=work(1,1);
        claims.offer(original.clone(),1);claims.begin(1).unwrap();
        claims.link_destination(&original.root,"destination-1",2).unwrap();claims.finish(&original.event);
        let mut second=work(2,2);second.root="destination-1".into();
        assert_eq!(claims.offer(second.clone(),3),Offer::Queued);claims.begin(3).unwrap();
        claims.link_destination(&second.root,"destination-2",4).unwrap();claims.finish(&second.event);
        let mut third=work(3,3);third.root="destination-2".into();
        assert_eq!(claims.offer(third,5),Offer::Queued);
        assert!(claims.begin(5).is_none(),"third same-origin claim must not bypass the hour cap");
        assert_eq!(claims.origin("destination-2"),"root-1");
    }
    #[test]
    fn finished_and_restored_events_keep_effective_turn_dedupe_in_ram() {
        let mut claims=Claims::default();
        let a=work(1,1);
        assert_eq!(claims.offer(a.clone(),1),Offer::Queued);
        assert!(claims.begin(1).is_some());
        claims.finish(&a.event);
        let mut b=work(2,1);b.turn=a.turn.clone();
        assert_eq!(claims.offer(b.clone(),2),Offer::Duplicate);
        let mut successor=Claims::default();
        successor.restore_at(a.clone(),1,2).unwrap();
        successor.finish(&a.event);
        assert_eq!(successor.offer(a,3),Offer::Duplicate);
        assert_eq!(successor.offer(b,3),Offer::Duplicate);
    }

    #[test]
    fn restored_ownership_reacquires_only_a_worker_not_a_new_claim() {
        let mut claims=Claims::default();
        for n in 0..5 { claims.restore_at(work(n,n),1,2).unwrap(); }
        for n in 0..4 { assert!(claims.resume(&format!("event-{n}"))); }
        assert!(!claims.resume("event-4"));
        assert!(!claims.resume("event-0"));
        assert!(!claims.resume("unknown"));
        claims.release_worker("event-0");
        assert!(claims.resume("event-4"));
        assert_eq!(claims.rates["root-4"].len(),1);
    }
    #[test]
    fn four_workers_and_same_root_coalescing_are_home_wide() {
        let mut c=Claims::default();
        assert_eq!(c.offer(work(1,1),1),Offer::Queued);
        assert_eq!(c.offer(work(1,1),1),Offer::Duplicate);
        for n in 2..=6 { assert_eq!(c.offer(work(n,n),1),Offer::Queued); }
        for _ in 0..4 { assert!(c.begin(2).is_some()); }
        assert!(c.begin(2).is_none());
        assert_eq!(c.offer(work(100,1),2),Offer::Busy);
        c.release_worker("event-1");
        assert!(c.begin(3).is_some());
    }
    #[test]
    fn failed_review_uncertain_claims_count_without_persisting_history() {
        let mut c=Claims::default();
        for n in 1..=2 {
            assert_eq!(c.offer(work(n,1),n as u64),Offer::Queued);
            assert!(c.begin(n as u64).is_some());
            c.finish(&format!("event-{n}"));
        }
        assert_eq!(c.offer(work(3,1),3),Offer::Queued);
        assert!(c.begin(3).is_none());
        assert!(c.begin(HOUR+3).is_some());
        c.release_worker("event-3"); // uncertain keeps event/root ownership
        assert_eq!(c.offer(work(4,1),HOUR+4),Offer::Busy);
        let mut successor=Claims::default();
        successor.restore(work(3,1)).unwrap();
        assert_eq!(successor.offer(work(4,1),HOUR+4),Offer::Busy);
        assert!(successor.begin(HOUR+4).is_none());
        successor.finish("event-3");
        assert_eq!(successor.offer(work(5,1),HOUR+5),Offer::Queued);
        assert!(successor.begin(HOUR+5).is_some()); // cleaned history deliberately lost on restart
    }
    #[test]
    fn bounded_queue_and_recent_state_never_spill_or_erase_uncertain_authority() {
        let mut c=Claims::default();
        for n in 0..PENDING { assert_eq!(c.offer(work(n,n),1),Offer::Queued); }
        assert_eq!(c.offer(work(PENDING,PENDING),1),Offer::Capacity);
        for n in 0..ACTIVE { let _=c.restore(work(n+1000,n+1000)); }
        assert!(c.restore(work(99999,99999)).is_err());
    }
}
