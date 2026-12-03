#![no_main]
use libfuzzer_sys::fuzz_target;
use streamforge_rs::rtp::{Codec,Continuity,Packet};
use streamforge_rs::torrent::{Magnet,http::parse_range};
fuzz_target!(|data:&[u8]|{
    let _=Packet::parse(data);
    if data.len()<=65536{let mut packet=data.to_vec();if let Ok(mut continuity)=Continuity::new(Codec::Vp8,3000){let _=continuity.rewrite(&mut packet);continuity.segment();let _=continuity.rewrite(&mut packet);}}
    if let Ok(text)=std::str::from_utf8(data){let _=parse_range(text,u64::MAX);let _=Magnet::parse(text);}
});
