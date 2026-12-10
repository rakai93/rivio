use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::Duration;

use error_stack::Report;
use simple_dns::rdata::RData;
use simple_dns::{CLASS, Name, Packet, PacketFlag, QCLASS, QTYPE, Question, TYPE};

use crate::ResolveError;

/// A resolved DNS record with its address and time-to-live.
#[derive(Debug, Clone)]
pub struct ResolvedRecord {
    /// The resolved IP address.
    pub addr: IpAddr,
    /// Time-to-live for this record.
    pub ttl: Duration,
}

/// Builds a DNS query packet for an A record lookup.
pub fn build_a_query(host: &str, id: u16) -> Result<Vec<u8>, Report<ResolveError>> {
    build_query(host, id, TYPE::A)
}

/// Builds a DNS query packet for an AAAA record lookup.
pub fn build_aaaa_query(host: &str, id: u16) -> Result<Vec<u8>, Report<ResolveError>> {
    build_query(host, id, TYPE::AAAA)
}

fn build_query(host: &str, id: u16, record_type: TYPE) -> Result<Vec<u8>, Report<ResolveError>> {
    let name = Name::new(host).map_err(|_| Report::new(ResolveError::InvalidName))?;
    let question = Question::new(
        name,
        QTYPE::TYPE(record_type),
        QCLASS::CLASS(CLASS::IN),
        false,
    );

    let mut packet = Packet::new_query(id);
    packet.set_flags(PacketFlag::RECURSION_DESIRED);
    packet.questions.push(question);

    packet
        .build_bytes_vec_compressed()
        .map_err(|_| Report::new(ResolveError::QueryBuild))
}

/// Parses a DNS response and extracts A/AAAA records with their TTLs.
pub fn parse_response(buf: &[u8]) -> Result<Vec<ResolvedRecord>, Report<ResolveError>> {
    let packet = Packet::parse(buf).map_err(|_| Report::new(ResolveError::ResponseParse))?;

    let mut records = Vec::new();
    for rr in packet.answers.iter() {
        match rr.rdata {
            RData::A(ref a) => {
                records.push(ResolvedRecord {
                    addr: IpAddr::V4(Ipv4Addr::from(a.address)),
                    ttl: Duration::from_secs(u64::from(rr.ttl)),
                });
            }
            RData::AAAA(ref aaaa) => {
                records.push(ResolvedRecord {
                    addr: IpAddr::V6(Ipv6Addr::from(aaaa.address)),
                    ttl: Duration::from_secs(u64::from(rr.ttl)),
                });
            }
            _ => {}
        }
    }

    Ok(records)
}

#[cfg(test)]
mod tests {
    use simple_dns::{ResourceRecord, rdata};

    use super::*;

    #[test]
    fn builds_a_query_packet() {
        let buf = build_a_query("example.com", 0x1234).unwrap();
        let packet = Packet::parse(&buf).unwrap();

        assert_eq!(packet.id(), 0x1234);
        assert_eq!(packet.questions.len(), 1);
        assert_eq!(packet.questions[0].qtype, QTYPE::TYPE(TYPE::A));
        assert_eq!(packet.questions[0].qclass, QCLASS::CLASS(CLASS::IN));
    }

    #[test]
    fn builds_aaaa_query_packet() {
        let buf = build_aaaa_query("example.com", 0xABCD).unwrap();
        let packet = Packet::parse(&buf).unwrap();

        assert_eq!(packet.id(), 0xABCD);
        assert_eq!(packet.questions.len(), 1);
        assert_eq!(packet.questions[0].qtype, QTYPE::TYPE(TYPE::AAAA));
    }

    #[test]
    fn parses_response_with_a_record() {
        let mut packet = Packet::new_reply(0x1234);
        let name = Name::new("example.com").unwrap();
        let rr = ResourceRecord::new(
            name,
            CLASS::IN,
            300,
            RData::A(rdata::A {
                address: u32::from(Ipv4Addr::new(93, 184, 216, 34)),
            }),
        );
        packet.answers.push(rr);

        let buf = packet.build_bytes_vec_compressed().unwrap();
        let records = parse_response(&buf).unwrap();

        assert_eq!(records.len(), 1);
        assert_eq!(records[0].addr, IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34)));
        assert_eq!(records[0].ttl, Duration::from_secs(300));
    }

    #[test]
    fn parses_response_with_aaaa_record() {
        let mut packet = Packet::new_reply(0x5678);
        let name = Name::new("example.com").unwrap();
        let addr: u128 = Ipv6Addr::new(
            0x2606, 0x2800, 0x0220, 0x0001, 0x0248, 0x1893, 0x25c8, 0x1946,
        )
        .into();
        let rr = ResourceRecord::new(
            name,
            CLASS::IN,
            600,
            RData::AAAA(rdata::AAAA { address: addr }),
        );
        packet.answers.push(rr);

        let buf = packet.build_bytes_vec_compressed().unwrap();
        let records = parse_response(&buf).unwrap();

        assert_eq!(records.len(), 1);
        assert!(matches!(records[0].addr, IpAddr::V6(_)));
        assert_eq!(records[0].ttl, Duration::from_secs(600));
    }

    #[test]
    fn returns_error_for_invalid_hostname() {
        // A label longer than 63 characters is invalid per DNS spec
        let long_label = "a".repeat(64);
        let result = build_a_query(&long_label, 1);
        assert!(result.is_err());
    }

    #[test]
    fn returns_empty_for_no_answer_records() {
        let packet = Packet::new_reply(0x1234);
        let buf = packet.build_bytes_vec_compressed().unwrap();
        let records = parse_response(&buf).unwrap();
        assert!(records.is_empty());
    }
}
