//! 파일 앞부분 바이트(시그니처)로 실제 형식을 확인한다.

/// 완료 확인 때 스토리지에서 읽는 앞부분 길이.
pub const SIGNATURE_BYTES: usize = 32;

const IMAGE_BRANDS: [&[u8; 4]; 12] =
    [b"heic", b"heix", b"hevc", b"hevx", b"heim", b"heis", b"hevm", b"hevs", b"mif1", b"msf1", b"avif", b"avis"];
const AUDIO_BRANDS: [&[u8; 4]; 3] = [b"M4A ", b"M4B ", b"M4P "];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signature {
    Jpeg,
    Png,
    Gif,
    Webp,
    Wav,
    /// ISO 미디어 중 HEIF·AVIF 이미지 brand
    IsoImage,
    /// ISO 미디어 중 이미지·음성 brand 가 아닌 것
    IsoVideo,
    /// ISO 미디어 중 이미지 brand 가 아닌 것
    IsoAudio,
    Matroska,
    Ogg,
    Mp3,
    AacAdts,
    Amr,
    Caf,
}

impl Signature {
    pub const ALL: [Self; 14] = [
        Self::Jpeg,
        Self::Png,
        Self::Gif,
        Self::Webp,
        Self::Wav,
        Self::IsoImage,
        Self::IsoVideo,
        Self::IsoAudio,
        Self::Matroska,
        Self::Ogg,
        Self::Mp3,
        Self::AacAdts,
        Self::Amr,
        Self::Caf,
    ];

    pub fn matches(self, head: &[u8]) -> bool {
        match self {
            Self::Jpeg => head.starts_with(&[0xFF, 0xD8, 0xFF]),
            Self::Png => head.starts_with(&[0x89, 0x50, 0x4E, 0x47]),
            Self::Gif => head.starts_with(b"GIF8"),
            Self::Webp => head.starts_with(b"RIFF") && at(head, 8, b"WEBP"),
            Self::Wav => head.starts_with(b"RIFF") && at(head, 8, b"WAVE"),
            Self::IsoImage => iso_brand(head).is_some_and(|brand| IMAGE_BRANDS.contains(&brand)),
            Self::IsoVideo => {
                iso_brand(head).is_some_and(|brand| !IMAGE_BRANDS.contains(&brand) && !AUDIO_BRANDS.contains(&brand))
            }
            Self::IsoAudio => iso_brand(head).is_some_and(|brand| !IMAGE_BRANDS.contains(&brand)),
            Self::Matroska => head.starts_with(&[0x1A, 0x45, 0xDF, 0xA3]),
            Self::Ogg => head.starts_with(b"OggS"),
            Self::Mp3 => head.starts_with(b"ID3") || is_mpeg_frame_sync(head),
            Self::AacAdts => head.starts_with(&[0xFF, 0xF1]) || head.starts_with(&[0xFF, 0xF9]),
            Self::Amr => head.starts_with(b"#!AMR"),
            Self::Caf => head.starts_with(b"caff"),
        }
    }
}

fn at(head: &[u8], offset: usize, expected: &[u8]) -> bool {
    head.get(offset..offset + expected.len()) == Some(expected)
}

fn iso_brand(head: &[u8]) -> Option<&[u8; 4]> {
    if !at(head, 4, b"ftyp") {
        return None;
    }
    head.get(8..12)?.try_into().ok()
}

/// MPEG 오디오 프레임 동기(11비트 1) + layer 가 0 이 아님. AAC ADTS(layer 0)와 구분한다.
fn is_mpeg_frame_sync(head: &[u8]) -> bool {
    matches!(head, [0xFF, second, ..] if second & 0xE0 == 0xE0 && second & 0x06 != 0)
}

#[cfg(test)]
mod tests {
    use super::Signature::*;
    use super::*;

    fn bytes(parts: &[&[u8]]) -> Vec<u8> {
        let mut bytes = parts.concat();
        bytes.resize(SIGNATURE_BYTES, 0);
        bytes
    }

    fn iso(brand: &[u8]) -> Vec<u8> {
        bytes(&[&[0, 0, 0, 0x18], b"ftyp", brand])
    }

    #[test]
    fn each_signature_recognizes_only_its_format() {
        assert!(Jpeg.matches(&bytes(&[&[0xFF, 0xD8, 0xFF, 0xE0]])));
        assert!(!Jpeg.matches(&bytes(&[&[0x89], b"PNG"])));
        assert!(Png.matches(&bytes(&[&[0x89], b"PNG"])));
        assert!(Gif.matches(&bytes(&[b"GIF89a"])));
        assert!(Webp.matches(&bytes(&[b"RIFF", &[0, 0, 0, 0], b"WEBP"])));
        assert!(!Webp.matches(&bytes(&[b"RIFF", &[0, 0, 0, 0], b"WAVE"])));
        assert!(Wav.matches(&bytes(&[b"RIFF", &[0, 0, 0, 0], b"WAVE"])));
        assert!(Matroska.matches(&bytes(&[&[0x1A, 0x45, 0xDF, 0xA3]])));
        assert!(Ogg.matches(&bytes(&[b"OggS"])));
        assert!(Amr.matches(&bytes(&[b"#!AMR\n"])));
        assert!(Caf.matches(&bytes(&[b"caff"])));
    }

    #[test]
    fn mp3_recognizes_id3_or_frame_sync_and_differs_from_aac_adts() {
        assert!(Mp3.matches(&bytes(&[b"ID3"])));
        assert!(Mp3.matches(&bytes(&[&[0xFF, 0xFB]])));
        assert!(!Mp3.matches(&bytes(&[&[0xFF, 0xF1]])));
        assert!(AacAdts.matches(&bytes(&[&[0xFF, 0xF1]])));
        assert!(AacAdts.matches(&bytes(&[&[0xFF, 0xF9]])));
        assert!(!AacAdts.matches(&bytes(&[&[0xFF, 0xFB]])));
    }

    #[test]
    fn iso_media_is_split_into_image_video_audio_by_brand() {
        assert!(IsoImage.matches(&iso(b"heic")));
        assert!(IsoImage.matches(&iso(b"avif")));
        assert!(!IsoImage.matches(&iso(b"isom")));
        assert!(IsoVideo.matches(&iso(b"isom")));
        assert!(IsoVideo.matches(&iso(b"qt  ")));
        assert!(!IsoVideo.matches(&iso(b"M4A ")));
        assert!(!IsoVideo.matches(&iso(b"heic")));
        assert!(IsoAudio.matches(&iso(b"M4A ")));
        assert!(IsoAudio.matches(&iso(b"mp42")));
        assert!(!IsoAudio.matches(&iso(b"heic")));
        assert!(!IsoVideo.matches(&bytes(&[b"not an iso file"])));
    }

    #[test]
    fn too_short_bytes_match_no_format() {
        assert!(Signature::ALL.iter().all(|signature| !signature.matches(&[])));
    }
}
