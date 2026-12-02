use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

#[derive(Clone, Debug)]
struct EmojiEntry {
    code: String,
    asset_id: String,
    label: String,
    aliases: &'static [&'static str],
    fallback_glyph: &'static str,
    skin_tone_stem: Option<&'static str>,
    base_code: Option<String>,
}

struct SkinToneDef {
    prefix: &'static str,
    prefix_lower: &'static str,
    label: &'static str,
}

const SKIN_TONES: &[SkinToneDef] = &[
    SkinToneDef {
        prefix: "MediumLight",
        prefix_lower: "mediumlight",
        label: "偏浅肤色",
    },
    SkinToneDef {
        prefix: "MediumDark",
        prefix_lower: "mediumdark",
        label: "偏深肤色",
    },
    SkinToneDef {
        prefix: "Light",
        prefix_lower: "light",
        label: "浅肤色",
    },
    SkinToneDef {
        prefix: "Medium",
        prefix_lower: "medium",
        label: "中等肤色",
    },
    SkinToneDef {
        prefix: "Dark",
        prefix_lower: "dark",
        label: "深肤色",
    },
];

const UNICODE_SKIN_MODIFIERS: &[(char, &str, &str)] = &[
    ('\u{1F3FB}', "Light", "浅肤色"),
    ('\u{1F3FC}', "MediumLight", "偏浅肤色"),
    ('\u{1F3FD}', "Medium", "中等肤色"),
    ('\u{1F3FE}', "MediumDark", "偏深肤色"),
    ('\u{1F3FF}', "Dark", "深肤色"),
];

type RawEntryTuple = (
    &'static str,
    &'static str,
    &'static str,
    &'static [&'static str],
    &'static str,
    Option<&'static str>,
);

const RAW_ENTRIES: &[RawEntryTuple] = &[
    // Quick
    ("THUMBSUP", "thumbsup", "赞", &["赞", "点赞", "强", "大拇指", "thumbsup"], "👍", Some("Thumbsup")),
    ("OK", "ok", "OK", &["OK", "ok", "好的", "没问题", "收到"], "👌", None),
    ("DONE", "done", "完成", &["完成", "已完成", "DONE", "done", "搞定"], "✅", None),
    ("JIAYI", "jiayi", "加一", &["加一", "+1", "JIAYI", "附议"], "+1", None),
    ("HEART", "heart", "爱心", &["爱心", "红心", "心"], "❤️", None),
    ("APPLAUSE", "applause", "鼓掌", &["鼓掌", "赞赏", "拍手"], "👏", Some("Applause")),
    ("THANKS", "thanks", "感谢", &["双手合十", "感谢", "谢谢", "拜托"], "🙏", Some("Thanks")),
    ("LGTM", "lgtm", "LGTM", &["LGTM", "lgtm", "通过"], "LGTM", None),
    // Work & Badges
    ("OnIt", "onit", "马上处理", &["马上处理", "处理中", "正在处理"], "⚡", None),
    ("OneSecond", "onesecond", "稍等", &["稍等", "等一下"], "⏳", None),
    ("Get", "get", "了解", &["了解", "知道了", "明白"], "Get", None),
    ("YouAreTheBest", "youarethebest", "你最棒", &["你最棒", "太棒了", "优秀"], "🌟", None),
    ("OKR", "okr", "OKR", &["OKR", "目标"], "OKR", None),
    ("Yes", "yes", "对", &["对", "是的", "可以"], "✔", None),
    ("No", "no", "不", &["不", "不行", "拒绝"], "✖", None),
    ("CheckMark", "checkmark", "对勾", &["对勾", "打勾", "已核"], "✅", None),
    ("CrossMark", "crossmark", "叉", &["叉", "取消"], "❌", None),
    ("MinusOne", "minusone", "减一", &["减一", "-1"], "-1", None),
    ("Hundred", "hundred", "满分", &["100", "100分", "满分"], "💯", None),
    ("Typing", "typing", "敲键盘", &["敲键盘", "打字", "码字", "忙碌输入"], "⌨️", None),
    ("StatusFlashOfInspiration", "idea", "灵光一闪", &["灵光一闪", "灵感", "好主意"], "💡", None),
    ("Pin", "pin", "置顶", &["置顶", "钉住"], "📌", None),
    ("Fire", "fire", "火热", &["火", "火热", "着火"], "🔥", None),
    ("AWESOMEN", "awesomen", "牛", &["牛", "太强了", "666"], "🐮", None),
    ("GoGoGo", "gogogo", "冲冲冲", &["冲冲冲", "奥利给", "出发"], "🚀", None),
    ("VRHeadset", "vrheadset", "VR", &["VR", "沉浸体验"], "🥽", None),
    ("HEADSET", "headset", "戴耳机", &["耳机", "听歌", "语音中"], "🎧", None),
    ("MeMeMe", "mememe", "选我", &["选我", "举手", "我来"], "🙋", None),
    ("Partying", "partying", "狂欢", &["狂欢", "派对", "吹哨庆祝"], "🥳", None),
    ("Shrug", "shrug", "耸肩", &["耸肩", "摊手", "随缘"], "🤷", None),
    ("2026", "year2026", "2026", &["2026", "新年快乐"], "🎊", None),
    ("2022", "year2022", "2022", &["2022"], "🎊", None),
    // Gestures
    ("ThumbsDown", "thumbsdown", "踩", &["踩", "弱"], "👎", Some("Thumbsdown")),
    ("MUSCLE", "muscle", "加油", &["加油", "努力", "强壮", "奋斗"], "💪", Some("Muscle")),
    ("FINGERHEART", "fingerheart", "比心", &["送心", "比心", "小心心"], "🫰", Some("Fingerheart")),
    ("FISTBUMP", "fistbump", "碰拳", &["碰拳", "击拳"], "🤜", Some("Fistbump")),
    ("SALUTE", "salute", "抱拳", &["抱拳", "拜托了"], "🙏", Some("Salute")),
    ("SHAKE", "shake", "握手", &["握手", "合作"], "🤝", Some("Shake")),
    ("HIGHFIVE", "highfive", "击掌", &["击掌", "拍掌"], "🙌", Some("Highfive")),
    ("WAVE", "wave", "挥手", &["挥手", "拜拜", "你好", "再见"], "👋", Some("Wave")),
    ("HUG", "hug", "拥抱", &["抱抱", "拥抱"], "🤗", None),
    ("UPPERLEFT", "upperleft", "指", &["去吧", "冲鸭", "左上", "指"], "👆", Some("UpperLeft")),
    ("PRAISE", "praise", "OK手势", &["OK手势", "真棒", "稳"], "👌", Some("Praise")),
    ("CLAP", "clap", "拍手", &["拍手", "鼓掌欢迎"], "👏", Some("Clap")),
    ("FlowerHand", "flowerhand", "送花", &["送花", "小红花给你"], "💐", Some("FlowerHand")),
    // Faces
    ("SMILE", "smile", "微笑", &["微笑", "笑脸"], "😊", None),
    ("BLUSH", "blush", "害羞", &["害羞", "脸红"], "😳", None),
    ("LAUGH", "laugh", "大笑", &["大笑", "哈哈"], "😄", None),
    ("LOL", "lol", "笑哭", &["笑哭", "破涕为笑"], "😂", None),
    ("SMIRK", "smirk", "偷笑", &["新月脸", "坏笑", "偷笑"], "😏", None),
    ("FACEPALM", "facepalm", "捂脸", &["捂脸", "破防"], "🤦", None),
    ("LOVE", "love", "花痴", &["花痴", "喜爱"], "😍", None),
    ("WINK", "wink", "眨眼", &["眨眼", "调皮", "wink"], "😉", None),
    ("PROUD", "proud", "得意", &["骄傲", "墨镜", "酷"], "😎", None),
    ("SMART", "smart", "机智", &["机智", "聪明", "推眼镜"], "🤓", None),
    ("THINKING", "thinking", "思考", &["思考", "想一想"], "🤔", None),
    ("SOB", "sob", "泣不成声", &["泣不成声", "爆哭", "大哭"], "😭", None),
    ("CRY", "cry", "流泪", &["流泪", "委屈", "泪目"], "😢", None),
    ("SPEECHLESS", "speechless", "黑线", &["黑线", "无语"], "😓", None),
    ("ANGRY", "angry", "发怒", &["怒", "生气", "愤怒"], "😠", None),
    ("WOW", "wow", "惊讶", &["惊讶", "哇"], "😮", None),
    ("DIZZY", "dizzy", "晕", &["晕", "头晕"], "😵", None),
    ("SHHH", "shhh", "嘘", &["嘘", "安静", "保密"], "🤫", None),
    ("SLEEP", "sleep", "睡觉", &["睡觉", "晚安"], "😴", None),
    ("GLANCE", "glance", "白眼", &["白眼", "斜眼"], "🙄", None),
    ("FROWN", "frown", "皱眉", &["皱眉", "难过"], "😞", None),
    ("SICK", "sick", "生病", &["生病", "感冒", "口罩"], "😷", None),
    ("KISS", "kiss", "飞吻", &["飞吻", "亲亲"], "😘", None),
    ("MONEY", "money", "发财", &["发财", "暴富"], "🤑", None),
    ("SKULL", "skull", "骷髅", &["骷髅", "寄了"], "💀", None),
    ("SLIGHT", "slight", "微笑狗", &["浅笑", "狗头微笑", "微微笑"], "🙂", None),
    ("XBLUSH", "xblush", "憨笑", &["憨笑", "眯眼笑"], "😁", None),
    ("INNOCENTSMILE", "innocentsmile", "露齿笑", &["露齿笑", "傻笑"], "😃", None),
    ("CHUCKLE", "chuckle", "坏笑", &["呲牙", "缺牙大笑", "嘿嘿"], "😆", None),
    ("TEARS", "tears", "眼泪汪汪", &["眼泪汪汪", "可怜", "想哭"], "🥹", None),
    ("WITTY", "witty", "灵光", &["灵光", "小机灵", "点子"], "😏", None),
    ("NOSEPICK", "nosepick", "抠鼻", &["抠鼻", "无聊", "挖鼻孔"], "🥱", None),
    ("SLAP", "slap", "打脸", &["打脸", "鞋印"], "🤦", None),
    ("SPITBLOOD", "spitblood", "吐血", &["吐血", "血槽空了"], "😵", None),
    ("ERROR", "error", "黑脸", &["黑脸", "懵", "尴尬黑"], "🌑", None),
    ("EMBARRASSED", "embarrassed", "流汗", &["流汗", "尴尬", "擦汗"], "😰", None),
    ("FullMoonFace", "fullmoonface", "月亮脸", &["月亮脸", "黑煤球", "微笑黑"], "🌚", None),
    ("TOASTED", "toasted", "海绵笑", &["呲牙笑", "咧嘴大笑"], "😬", None),
    ("EYESCLOSED", "eyesclosed", "闭眼", &["闭眼", "惬意", "享受"], "😌", None),
    ("SMOOCH", "smooch", "亲亲", &["嘟嘴", "么么"], "😗", None),
    ("DROOL", "drool", "星星眼", &["星星眼", "崇拜", "厉害"], "🤩", None),
    ("OBSESSED", "obsessed", "爱心笑", &["爱心笑", "超喜欢"], "😍", None),
    ("TRICK", "trick", "调皮", &["调皮", "吐舌眨眼"], "😜", None),
    ("YEAH", "yeah", "耶", &["耶", "比耶", "胜利"], "✌️", None),
    ("CRAZY", "crazy", "抓狂", &["抓狂", "眼花", "崩溃"], "🤪", None),
    ("TEASE", "tease", "鬼脸", &["鬼脸", "吐舌", "略略略"], "😝", None),
    ("SHOWOFF", "showoff", "炫耀", &["炫耀", "闪亮", "帅"], "😎", None),
    ("COMFORT", "comfort", "揉揉", &["揉揉", "安慰", "摸摸头"], "🤗", None),
    ("SHY", "shy", "害羞", &["害羞", "脸红", "脸红鼓气"], "😳", None),
    ("SILENT", "silent", "闭嘴", &["闭嘴", "封口", "不说话"], "🤐", None),
    ("WHAT", "what", "疑问", &["疑问", "问号", "啥"], "❓", None),
    ("SMUG", "smug", "得意笑", &["坏笑托腮", "得意"], "😏", None),
    ("HAUGHTY", "haughty", "哼", &["哼", "傲娇", "不服"], "😤", None),
    ("WAIL", "wail", "哇哇大哭", &["哇哇大哭", "嚎啕大哭"], "😭", None),
    ("BLUBBER", "blubber", "泪奔", &["泪奔", "痛哭"], "😭", None),
    ("WHIMPER", "whimper", "委屈", &["委屈", "手指对点", "可怜"], "🥺", None),
    ("WRONGED", "wronged", "楚楚可怜", &["楚楚可怜", "求安慰"], "🥺", None),
    ("LOOKDOWN", "lookdown", "翻白眼", &["翻白眼", "无语斜眼"], "😒", None),
    ("SCOWL", "scowl", "大怒", &["大怒", "怒吼"], "🤬", None),
    ("STRIVE", "strive", "奋斗", &["奋斗头带", "拼了", "努力奋斗"], "😤", None),
    ("SHOCKED", "shocked", "惊呆", &["惊呆", "惊恐", "吓一跳"], "😱", None),
    ("TERROR", "terror", "惊恐", &["惊恐", "捂脸尖叫"], "😱", None),
    ("PETRIFIED", "petrified", "石化", &["石化", "裂开", "呆住"], "🗿", None),
    ("DROWSY", "drowsy", "犯困", &["犯困", "冒泡", "困倦"], "😪", None),
    ("DULL", "dull", "发呆", &["发呆", "放空", "呆"], "😐", None),
    ("YAWN", "yawn", "打哈欠", &["打哈欠", "好困"], "🥱", None),
    ("PUKE", "puke", "呕吐", &["吐", "呕吐", "难受"], "🤮", None),
    ("BETRAYED", "betrayed", "绿帽", &["绿了", "猜疑", "警惕"], "😒", None),
    ("Sigh", "sigh", "叹气", &["叹气", "算了"], "😮‍💨", None),
    ("TONGUE", "tongue", "舔屏", &["吐舌", "馋了"], "😛", None),
    ("ThanksFace", "thanksface", "多谢", &["多谢", "感恩笑"], "🙏", None),
    ("SaluteFace", "saluteface", "敬礼", &["敬礼", "收到敬礼"], "🫡", None),
    ("ClownFace", "clownface", "小丑", &["小丑", "自嘲", "整活"], "🤡", None),
    ("BeamingFace", "beamingface", "开心笑", &["开心笑", "满面春风"], "😁", None),
    ("Delighted", "delighted", "喜悦", &["喜悦", "笑开花"], "😊", None),
    ("ColdSweat", "coldsweat", "冷汗", &["冷汗", "尴尬笑", "慌张"], "😅", None),
    ("SWEAT", "sweat", "汗颜", &["汗颜", "擦汗笑"], "😅", None),
    ("ENOUGH", "enough", "够了", &["够了", "别说了"], "😑", None),
    ("JOYFUL", "joyful", "欢喜", &["欢喜", "呵呵"], "😄", None),
    ("ChuckleGrin", "tearygrin", "笑哭了", &["仰头笑哭", "太好笑了"], "😂", None),
    // Animals
    ("RoarForYou", "tiger", "萌虎打Call", &["萌虎打Call", "虎虎生威", "老虎"], "🐯", None),
    ("HUSKY", "husky", "二哈", &["二哈", "哈士奇"], "🐺", None),
    ("CALF", "calf", "小牛", &["小牛", "牛牛", "粉牛"], "🐮", None),
    ("BULL", "bull", "牛气", &["牛气冲天", "公牛"], "🐂", None),
    ("BEAR", "bear", "小熊", &["小熊", "熊熊", "流汗熊"], "🐻", None),
    ("CAT", "cat", "猫猫", &["猫猫", "小猫", "无语猫"], "🐱", None),
    ("MONKEY", "monkey", "捂眼猴", &["捂眼猴", "非礼勿视", "猴子"], "🙈", None),
    ("JubilantRabbit", "rabbit", "兔年欢呼", &["欢呼兔", "兔子", "兔兔"], "🐰", None),
    ("HappyDragon", "dragon", "喜龙", &["喜龙", "龙头", "龙"], "🐲", None),
    ("SNAKE", "snake", "小青蛇", &["小蛇", "青蛇"], "🐍", None),
    ("HORSE", "horse", "马", &["小马", "马到成功"], "🐴", None),
    ("SHIBA", "shiba", "柴犬", &["狗头", "柴犬", "汪"], "🐶", None),
    // Objects, Food, Festive & Sports
    ("PARTY", "party", "撒花", &["撒花", "庆祝"], "🎉", None),
    ("Trophy", "trophy", "奖杯", &["奖杯", "冠军"], "🏆", None),
    ("ROSE", "rose", "小红花", &["送你小红花", "小红花", "玫瑰"], "🌹", None),
    ("GIFT", "gift", "礼物", &["礼物"], "🎁", None),
    ("CAKE", "cake", "蛋糕", &["蛋糕", "生日"], "🎂", None),
    ("REDPACKET", "redpacket", "红包", &["红包"], "🧧", None),
    ("Coffee", "coffee", "咖啡", &["咖啡"], "☕", None),
    ("BubbleTea", "bubbletea", "奶茶", &["奶茶"], "🧋", None),
    ("BEER", "beer", "啤酒", &["啤酒", "干杯"], "🍺", None),
    ("EatingFood", "eatingfood", "吃饭", &["吃饭", "干饭"], "🍜", None),
    ("BOMB", "bomb", "炸弹", &["炸弹", "爆了"], "💣", None),
    ("HEARTBROKEN", "heartbroken", "心碎", &["心碎", "裂开"], "💔", None),
    ("HAMMER", "hammer", "敲打", &["敲打", "锤子"], "🔨", None),
    ("Lemon", "lemon", "柠檬", &["柠檬", "酸了"], "🍋", None),
    ("LIPS", "lips", "红唇", &["红唇", "么么哒嘴"], "👄", None),
    ("CUCUMBER", "cucumber", "黄瓜", &["吃瓜", "黄瓜", "清脆"], "🥒", None),
    ("Drumstick", "drumstick", "鸡腿", &["鸡腿", "加鸡腿"], "🍗", None),
    ("Pepper", "pepper", "辣椒", &["辣椒", "辣到了"], "🌶️", None),
    ("CANDIEDHAWS", "candiedhaws", "糖葫芦", &["糖葫芦", "冰糖葫芦"], "🍡", None),
    ("RAINBOWPUKE", "rainbow", "彩虹", &["彩虹", "彩虹吐", "锦鲤"], "🌈", None),
    ("Music", "music", "音乐", &["音乐", "音符", "唱歌"], "🎵", None),
    ("TV", "tv", "电视", &["电视", "追剧"], "📺", None),
    ("Movie", "movie", "电影", &["电影", "开拍", "打板"], "🎬", None),
    ("Pumpkin", "pumpkin", "南瓜灯", &["南瓜", "万圣节"], "🎃", None),
    ("XmasTree", "xmastree", "圣诞树", &["圣诞树"], "🎄", None),
    ("Snowman", "snowman", "雪人", &["雪人", "下雪"], "⛄", None),
    ("XmasHat", "xmashat", "圣诞帽", &["圣诞帽"], "🎅", None),
    ("FIREWORKS", "fireworks", "烟花", &["烟花", "盛放"], "🎆", None),
    ("FORTUNE", "fortune", "发财麻将", &["发", "發", "发财了"], "🀄", None),
    ("LUCK", "luck", "福字", &["福", "福气"], "🧧", None),
    ("FIRECRACKER", "firecracker", "鞭炮", &["鞭炮", "噼里啪啦"], "🧨", None),
    ("StickyRiceBalls", "tangyuan", "汤圆", &["汤圆", "元宵"], "🥣", None),
    ("Mooncake", "mooncake", "月饼", &["月饼", "中秋"], "🥮", None),
    ("MoonRabbit", "moonrabbit", "玉兔赏月", &["玉兔", "赏月"], "🌕", None),
    ("POOP", "poop", "便便", &["便便", "翔", "搞笑屎"], "💩", None),
    ("18X", "eighteenx", "18禁", &["18禁", "18X", "少儿不宜"], "🔞", None),
    ("CLEAVER", "cleaver", "菜刀", &["菜刀", "警告"], "🔪", None),
    ("Soccer", "soccer", "足球", &["足球", "踢球"], "⚽", None),
    ("Basketball", "basketball", "篮球", &["篮球", "打球"], "🏀", None),
    // Status & Scenes
    ("Alarm", "alarm", "闹钟", &["闹钟", "提醒"], "⏰", None),
    ("Loudspeaker", "loudspeaker", "通知", &["喇叭", "广播"], "📢", None),
    ("GeneralDoNotDisturb", "dnd", "勿扰", &["请勿打扰", "勿扰"], "⛔", None),
    ("GeneralWorkFromHome", "wfh", "居家办公", &["居家办公", "远程办公"], "🏠", None),
    ("Status_PrivateMessage", "privatemessage", "请私聊", &["私聊", "小窗", "DM"], "💬", None),
    ("GeneralInMeetingBusy", "inmeeting", "开会中", &["开会中", "日程"], "📅", None),
    ("StatusReading", "reading", "看书中", &["阅读中", "看书", "查资料"], "📖", None),
    ("StatusInFlight", "inflight", "飞行中", &["飞行中", "坐飞机"], "✈️", None),
    ("GeneralBusinessTrip", "businesstrip", "出差中", &["出差中", "出差"], "🧳", None),
    ("StatusEnjoyLife", "enjoylife", "度假中", &["享受生活", "度假", "沙滩"], "🏖️", None),
    ("GeneralTravellingCar", "car", "开车中", &["在路上", "开车", "打车"], "🚗", None),
    ("StatusBus", "bus", "通勤中", &["通勤中", "公交", "班车"], "🚌", None),
    ("GeneralSun", "sun", "阳光灿烂", &["晴天", "好天气", "太阳"], "☀️", None),
    ("GeneralMoonRest", "moonrest", "休息中", &["休息中", "晚安月亮", "下班啦"], "🌙", None),
];

const EXTRA_UNICODE_CODE_MAP: &[(&str, &str)] = &[
    ("❤", "HEART"),
    ("❤️", "HEART"),
    ("♥", "HEART"),
    ("♥️", "HEART"),
    ("💕", "HEART"),
    ("💖", "HEART"),
    ("💗", "HEART"),
    ("😁", "XBLUSH"),
    ("😀", "INNOCENTSMILE"),
    ("😃", "INNOCENTSMILE"),
    ("😄", "LAUGH"),
    ("😂", "LOL"),
    ("🤣", "ChuckleGrin"),
    ("😡", "ANGRY"),
    ("🥳", "Partying"),
    ("🎉", "PARTY"),
    ("✨", "YouAreTheBest"),
    ("🚀", "GoGoGo"),
    ("🔥", "Fire"),
    ("👍", "THUMBSUP"),
    ("👌", "OK"),
    ("👏", "APPLAUSE"),
    ("🙏", "THANKS"),
    ("✅", "DONE"),
    ("💯", "Hundred"),
    ("🙌", "HIGHFIVE"),
    ("👋", "WAVE"),
    ("🤝", "SHAKE"),
    ("💪", "MUSCLE"),
    ("🫶", "FINGERHEART"),
    ("🫰", "FINGERHEART"),
    ("🫡", "SaluteFace"),
];

const EXCLUDED_BRACKET_TAGS: &[&str] = &[
    "图片",
    "文件",
    "视频",
    "语音",
    "表情",
    "卡片消息",
    "合并转发聊天记录",
    "非文本消息",
    "富文本消息",
    "deploy",
    "prod",
    "none",
];

const STANDALONE_DISALLOWED_KINDS: &[&str] = &[
    "image",
    "file",
    "video",
    "audio",
    "sticker",
    "system",
    "recalled",
    "merge_forward",
    "markdown",
    "code",
    "calendar",
    "todo",
    "vote",
    "hongbao",
    "folder",
    "location",
    "share_chat",
    "share_user",
];

struct EmojiIndex {
    code_index: HashMap<String, EmojiEntry>,
    asset_index: HashMap<String, EmojiEntry>,
    asset_order: Vec<&'static str>,
    alias_index: HashMap<String, EmojiEntry>,
    stem_index: HashMap<String, EmojiEntry>,
    unicode_glyph_index: HashMap<String, EmojiEntry>,
    excluded_tags: HashSet<&'static str>,
}

fn is_emoji_modifier_char(ch: char) -> bool {
    (0x1F3FB..=0x1F3FF).contains(&(ch as u32))
}

fn is_extended_pictographic(ch: char) -> bool {
    let cp = ch as u32;
    matches!(
        cp,
        0x203C
            | 0x2049
            | 0x2122
            | 0x2139
            | 0x2194..=0x2199
            | 0x21A9..=0x21AA
            | 0x231A..=0x231B
            | 0x2328
            | 0x23CF
            | 0x23E9..=0x23F3
            | 0x23F8..=0x23FA
            | 0x24C2
            | 0x25AA..=0x25AB
            | 0x25B6
            | 0x25C0
            | 0x25FB..=0x25FE
            | 0x2600..=0x27BF
            | 0x2934..=0x2935
            | 0x2B05..=0x2B07
            | 0x2B1B..=0x2B1C
            | 0x2B50
            | 0x2B55
            | 0x3030
            | 0x303D
            | 0x3297
            | 0x3299
            | 0x1F000..=0x1FAFF
    )
}

fn is_emoji_presentation_scalar(ch: char) -> bool {
    let cp = ch as u32;
    matches!(
        cp,
        0x231A..=0x231B
            | 0x23E9..=0x23EC
            | 0x23F0
            | 0x23F3
            | 0x25FD..=0x25FE
            | 0x2614..=0x2615
            | 0x2648..=0x2653
            | 0x267F
            | 0x2693
            | 0x26A1
            | 0x26AA..=0x26AB
            | 0x26BD..=0x26BE
            | 0x26C4..=0x26C5
            | 0x26CE
            | 0x26D4
            | 0x26EA
            | 0x26F2..=0x26F3
            | 0x26F5
            | 0x26FA
            | 0x26FD
            | 0x2705
            | 0x270A..=0x270B
            | 0x2728
            | 0x274C
            | 0x274E
            | 0x2753..=0x2755
            | 0x2757
            | 0x2795..=0x2797
            | 0x27B0
            | 0x27BF
            | 0x2B1B..=0x2B1C
            | 0x2B50
            | 0x2B55
            | 0x1F004
            | 0x1F0CF
            | 0x1F18E
            | 0x1F191..=0x1F19A
            | 0x1F201
            | 0x1F21A
            | 0x1F22F
            | 0x1F232..=0x1F236
            | 0x1F238..=0x1F23A
            | 0x1F250..=0x1F251
            | 0x1F300..=0x1F320
            | 0x1F32D..=0x1F335
            | 0x1F337..=0x1F37C
            | 0x1F37E..=0x1F393
            | 0x1F3A0..=0x1F3CA
            | 0x1F3CF..=0x1F3D3
            | 0x1F3E0..=0x1F3F0
            | 0x1F3F4
            | 0x1F3F8..=0x1F43E
            | 0x1F440
            | 0x1F442..=0x1F4FC
            | 0x1F4FF..=0x1F53D
            | 0x1F54B..=0x1F54E
            | 0x1F550..=0x1F567
            | 0x1F57A
            | 0x1F595..=0x1F596
            | 0x1F5A4
            | 0x1F5FB..=0x1F64F
            | 0x1F680..=0x1F6C5
            | 0x1F6CC
            | 0x1F6D0..=0x1F6D2
            | 0x1F6D5..=0x1F6D7
            | 0x1F6DC..=0x1F6DF
            | 0x1F6EB..=0x1F6EC
            | 0x1F6F4..=0x1F6FC
            | 0x1F7E0..=0x1F7EB
            | 0x1F7F0
            | 0x1F90C..=0x1F93A
            | 0x1F93C..=0x1F945
            | 0x1F947..=0x1F9FF
            | 0x1FA70..=0x1FA7C
            | 0x1FA80..=0x1FA89
            | 0x1FA8F..=0x1FAC6
            | 0x1FACE..=0x1FADC
            | 0x1FADF..=0x1FAE9
            | 0x1FAF0..=0x1FAF8
    )
}

fn is_regional_indicator(ch: char) -> bool {
    (0x1F1E6..=0x1F1FF).contains(&(ch as u32))
}

fn normalize_unicode_emoji_key(raw: &str) -> String {
    raw.chars()
        .filter(|&c| c != '\u{FE0F}' && !is_emoji_modifier_char(c))
        .collect()
}

fn emoji_index() -> &'static EmojiIndex {
    static IDX: OnceLock<EmojiIndex> = OnceLock::new();
    IDX.get_or_init(|| {
        let mut code_index = HashMap::new();
        let mut asset_index = HashMap::new();
        let mut asset_order = Vec::with_capacity(RAW_ENTRIES.len());
        let mut alias_index = HashMap::new();
        let mut stem_index = HashMap::new();
        let mut unicode_glyph_index = HashMap::new();

        for &(code, asset_id, label, aliases, fallback_glyph, skin_tone_stem) in RAW_ENTRIES {
            let entry = EmojiEntry {
                code: code.to_string(),
                asset_id: asset_id.to_string(),
                label: label.to_string(),
                aliases,
                fallback_glyph,
                skin_tone_stem,
                base_code: None,
            };
            code_index.insert(code.to_ascii_lowercase(), entry.clone());
            if !asset_index.contains_key(asset_id) {
                asset_index.insert(asset_id.to_string(), entry.clone());
                asset_order.push(asset_id);
            }
            alias_index.insert(label.to_lowercase(), entry.clone());
            for alias in aliases {
                let key = alias.trim().to_lowercase();
                if !key.is_empty() && !alias_index.contains_key(&key) {
                    alias_index.insert(key, entry.clone());
                }
            }
            if let Some(stem) = skin_tone_stem {
                stem_index.insert(stem.to_ascii_lowercase(), entry.clone());
            }
            if fallback_glyph.chars().any(is_extended_pictographic) {
                let key = normalize_unicode_emoji_key(fallback_glyph);
                if !key.is_empty() && !unicode_glyph_index.contains_key(&key) {
                    unicode_glyph_index.insert(key, entry);
                }
            }
        }

        if let Some(bus_entry) = code_index.get("statusbus").cloned() {
            code_index.insert("generalbus".to_string(), bus_entry);
        }
        if let Some(rainbow) = asset_index.get("rainbow").cloned() {
            code_index.insert(
                "eyesclosed_rainbow".to_string(),
                EmojiEntry {
                    code: "EYESCLOSED_RAINBOW".to_string(),
                    asset_id: rainbow.asset_id,
                    label: "彩虹吐".to_string(),
                    aliases: &["彩虹吐"],
                    fallback_glyph: rainbow.fallback_glyph,
                    skin_tone_stem: rainbow.skin_tone_stem,
                    base_code: None,
                },
            );
        }
        for &(glyph, code) in EXTRA_UNICODE_CODE_MAP {
            if let Some(entry) = code_index.get(&code.to_ascii_lowercase()).cloned() {
                let key = normalize_unicode_emoji_key(glyph);
                if !key.is_empty() {
                    unicode_glyph_index.insert(key, entry);
                }
            }
        }

        EmojiIndex {
            code_index,
            asset_index,
            asset_order,
            alias_index,
            stem_index,
            unicode_glyph_index,
            excluded_tags: EXCLUDED_BRACKET_TAGS.iter().copied().collect(),
        }
    })
}

fn apply_skin_tone(entry: &EmojiEntry, prefix: &str, tone_label: &str) -> EmojiEntry {
    if entry.skin_tone_stem.is_none() || prefix.is_empty() {
        return entry.clone();
    }
    let stem = entry.skin_tone_stem.unwrap_or("");
    let toned_code = format!("{prefix}{stem}");
    EmojiEntry {
        code: toned_code,
        asset_id: entry.asset_id.clone(),
        label: format!("{}（{tone_label}）", entry.label),
        aliases: entry.aliases,
        fallback_glyph: entry.fallback_glyph,
        skin_tone_stem: entry.skin_tone_stem,
        base_code: Some(entry.base_code.clone().unwrap_or_else(|| entry.code.clone())),
    }
}

fn parse_skin_tone_prefix(token: &str) -> Option<(&str, &SkinToneDef)> {
    let trimmed = token.trim();
    let lower = trimmed.to_ascii_lowercase();
    for def in SKIN_TONES {
        if lower.starts_with(def.prefix_lower) && trimmed.len() > def.prefix.len() {
            return Some((&trimmed[def.prefix.len()..], def));
        }
    }
    None
}

fn resolve_lark_emoji(token: &str) -> Option<EmojiEntry> {
    let cleaned = token.trim();
    if cleaned.is_empty() {
        return None;
    }
    let idx = emoji_index();
    let lower = cleaned.to_ascii_lowercase();
    if let Some(found) = idx.code_index.get(&lower) {
        return Some(found.clone());
    }
    if let Some((stem, def)) = parse_skin_tone_prefix(cleaned) {
        let stem_lower = stem.to_ascii_lowercase();
        if let Some(base) = idx
            .stem_index
            .get(&stem_lower)
            .or_else(|| idx.code_index.get(&stem_lower))
        {
            return Some(apply_skin_tone(base, def.prefix, def.label));
        }
    }
    for &asset_id in &idx.asset_order {
        if asset_id == lower
            && let Some(found) = idx.asset_index.get(asset_id)
        {
            return Some(found.clone());
        }
    }
    None
}

pub fn resolve_lark_emoji_fallback_base_code(token: &str) -> Option<String> {
    resolve_lark_emoji(token).and_then(|e| e.base_code)
}

fn resolve_lark_emoji_by_alias(alias: &str) -> Option<EmojiEntry> {
    let cleaned = alias.trim();
    if cleaned.is_empty() {
        return None;
    }
    let idx = emoji_index();
    let lower = cleaned.to_lowercase();
    if idx.excluded_tags.contains(lower.as_str()) {
        return None;
    }
    if let Some(found) = idx.alias_index.get(&lower) {
        return Some(found.clone());
    }
    if let Some((stem, def)) = parse_skin_tone_prefix(cleaned) {
        let stem_lower = stem.to_ascii_lowercase();
        if let Some(base) = idx
            .stem_index
            .get(&stem_lower)
            .or_else(|| idx.code_index.get(&stem_lower))
        {
            return Some(apply_skin_tone(base, def.prefix, def.label));
        }
    }
    None
}

pub fn resolve_lark_emoji_code(raw: &str) -> Option<String> {
    resolve_lark_emoji(raw)
        .or_else(|| resolve_lark_emoji_by_alias(raw))
        .map(|e| e.code)
}

fn resolve_unicode_emoji_to_lark(glyph: &str) -> Option<EmojiEntry> {
    let cleaned = glyph.trim();
    if cleaned.is_empty() {
        return None;
    }
    let idx = emoji_index();
    let key = normalize_unicode_emoji_key(cleaned);
    let base = idx.unicode_glyph_index.get(&key)?;
    for &(mod_ch, prefix, label) in UNICODE_SKIN_MODIFIERS {
        if cleaned.contains(mod_ch) {
            return Some(apply_skin_tone(base, prefix, label));
        }
    }
    Some(base.clone())
}

fn resolve_emoji_animation_preset(token_or_asset: &str, is_entry: bool) -> &'static str {
    let resolved_asset = if is_entry {
        token_or_asset.to_ascii_lowercase()
    } else {
        resolve_lark_emoji(token_or_asset)
            .or_else(|| resolve_unicode_emoji_to_lark(token_or_asset))
            .map(|e| e.asset_id)
            .unwrap_or_else(|| token_or_asset.to_ascii_lowercase())
    };
    let a = resolved_asset.as_str();
    if [
        "heart",
        "love",
        "kiss",
        "smooch",
        "fingerheart",
        "obsessed",
        "drool",
        "rose",
        "lips",
    ]
    .iter()
    .any(|k| a.contains(k))
    {
        return "heartbeat";
    }
    if [
        "wave",
        "clap",
        "applause",
        "highfive",
        "shake",
        "fistbump",
        "music",
        "flowerhand",
    ]
    .iter()
    .any(|k| a.contains(k))
    {
        return "wave";
    }
    if [
        "fire",
        "party",
        "partying",
        "fireworks",
        "firecracker",
        "gogogo",
        "rainbow",
        "trophy",
        "gift",
        "year2022",
        "year2026",
        "fortune",
        "luck",
    ]
    .iter()
    .any(|k| a.contains(k))
    {
        return "sparkle";
    }
    if [
        "angry",
        "scowl",
        "bomb",
        "shocked",
        "terror",
        "crazy",
        "dizzy",
        "sob",
        "cry",
        "wail",
        "blubber",
        "puke",
        "spitblood",
    ]
    .iter()
    .any(|k| a.contains(k))
    {
        return "shake";
    }
    if [
        "sleep",
        "drowsy",
        "yawn",
        "moonrest",
        "eyesclosed",
        "enjoylife",
        "bubbletea",
        "coffee",
        "beer",
    ]
    .iter()
    .any(|k| a.contains(k))
    {
        return "float";
    }
    if [
        "thumbsup",
        "thumbsdown",
        "ok",
        "done",
        "checkmark",
        "yes",
        "jiayi",
        "hundred",
        "lgtm",
        "salute",
        "muscle",
        "awesomen",
    ]
    .iter()
    .any(|k| a.contains(k))
    {
        return "bounce";
    }
    if ["thinking", "smart", "nod", "get", "onit", "mememe"]
        .iter()
        .any(|k| a.contains(k))
    {
        return "nod";
    }
    "spin-pop"
}

fn parse_emoji_text_segment(segment_text: &str, channel: &str, items: &mut Vec<Value>) -> bool {
    let chars: Vec<char> = segment_text.chars().collect();
    let len = chars.len();
    let mut i = 0usize;

    while i < len {
        let ch = chars[i];
        if ch.is_whitespace() {
            i += 1;
            continue;
        }

        // Check `[Tag]` Lark inline emoji
        if ch == '[' {
            let mut close = None;
            for (j, &c) in chars.iter().enumerate().skip(i + 1) {
                if j - (i + 1) > 20 {
                    break;
                }
                if c == '[' || c == '\n' {
                    break;
                }
                if c == ']' {
                    if j > i + 1 {
                        close = Some(j);
                    }
                    break;
                }
            }
            if let Some(end) = close {
                let inner: String = chars[i + 1..end].iter().collect();
                if let Some(entry) = resolve_lark_emoji_by_alias(&inner) {
                    let raw: String = chars[i..=end].iter().collect();
                    items.push(json!({
                        "kind": "hd_lark",
                        "token": entry.code,
                        "raw": raw,
                        "label": entry.label,
                        "animation": resolve_emoji_animation_preset(&entry.asset_id, true),
                    }));
                    if items.len() > 3 {
                        return false;
                    }
                    i = end + 1;
                    continue;
                }
            }
            return false;
        }

        // Try Unicode emoji grapheme cluster
        let start = i;
        if is_regional_indicator(ch) && i + 1 < len && is_regional_indicator(chars[i + 1]) {
            i += 2;
        } else if (ch.is_ascii_digit() || ch == '#' || ch == '*')
            && ((i + 1 < len && chars[i + 1] == '\u{20E3}')
                || (i + 2 < len && chars[i + 1] == '\u{FE0F}' && chars[i + 2] == '\u{20E3}'))
        {
            i += if chars[i + 1] == '\u{FE0F}' { 3 } else { 2 };
        } else if is_emoji_presentation_scalar(ch)
            || (is_extended_pictographic(ch)
                && i + 1 < len
                && (chars[i + 1] == '\u{FE0F}' || is_emoji_modifier_char(chars[i + 1])))
            || ch == '❤'
        {
            i += 1;
            while i < len {
                let next = chars[i];
                if next == '\u{FE0E}' {
                    return false;
                }
                if next == '\u{FE0F}' || is_emoji_modifier_char(next) {
                    i += 1;
                } else if next == '\u{200D}'
                    && i + 1 < len
                    && is_extended_pictographic(chars[i + 1])
                {
                    i += 2;
                } else {
                    break;
                }
            }
        } else {
            return false;
        }

        let raw: String = chars[start..i].iter().collect();
        if raw.contains('\u{FE0E}') {
            return false;
        }
        let hd_entry = if channel == "lark" {
            resolve_unicode_emoji_to_lark(&raw)
        } else {
            None
        };
        if let Some(entry) = hd_entry {
            items.push(json!({
                "kind": "hd_lark",
                "token": entry.code,
                "raw": raw,
                "label": entry.label,
                "animation": resolve_emoji_animation_preset(&entry.asset_id, true),
            }));
        } else {
            items.push(json!({
                "kind": "unicode",
                "token": raw,
                "raw": raw,
                "label": raw,
                "animation": resolve_emoji_animation_preset(&raw, false),
            }));
        }
        if items.len() > 3 {
            return false;
        }
    }
    true
}

/// Recognizes pure 1..3 emoji messages (Lark `[Tag]` / `post.emotion` / Unicode emoji) for frameless animated HD rendering.
pub fn parse_standalone_emoji_message(msg: &Value) -> Option<Vec<Value>> {
    if msg
        .get("attachments")
        .and_then(Value::as_array)
        .is_some_and(|a| !a.is_empty())
    {
        return None;
    }
    if msg.get("card").is_some_and(|c| !c.is_null()) {
        return None;
    }
    if msg
        .get("docLinks")
        .and_then(Value::as_array)
        .is_some_and(|a| !a.is_empty())
    {
        return None;
    }
    if let Some(kind) = msg.get("kind").and_then(Value::as_str)
        && STANDALONE_DISALLOWED_KINDS.contains(&kind)
    {
        return None;
    }

    let channel = msg
        .get("channel")
        .and_then(Value::as_str)
        .unwrap_or("lark");
    let mut items: Vec<Value> = Vec::new();

    if let Some(post) = msg.get("post").and_then(Value::as_object) {
        if post
            .get("title")
            .and_then(Value::as_str)
            .is_some_and(|t| !t.trim().is_empty())
        {
            return None;
        }
        let paragraphs = post.get("paragraphs").and_then(Value::as_array)?;
        for row in paragraphs {
            let els = row.as_array()?;
            for el in els {
                let tag = el.get("tag").and_then(Value::as_str).unwrap_or("");
                let emoji_type = el.get("emojiType").and_then(Value::as_str);
                if tag == "emotion"
                    && let Some(et) = emoji_type.filter(|s| !s.is_empty())
                {
                    let entry =
                        resolve_lark_emoji(et).or_else(|| resolve_lark_emoji_by_alias(et));
                    if let Some(entry) = entry {
                        items.push(json!({
                            "kind": "hd_lark",
                            "token": entry.code,
                            "raw": format!("[{et}]"),
                            "label": entry.label,
                            "animation": resolve_emoji_animation_preset(&entry.asset_id, true),
                        }));
                    } else {
                        items.push(json!({
                            "kind": "unicode",
                            "token": et,
                            "raw": format!("[{et}]"),
                            "label": et,
                            "animation": resolve_emoji_animation_preset(et, false),
                        }));
                    }
                    if items.len() > 3 {
                        return None;
                    }
                } else if tag == "text" {
                    let txt = el.get("text").and_then(Value::as_str).unwrap_or("");
                    if !parse_emoji_text_segment(txt, channel, &mut items) {
                        return None;
                    }
                } else {
                    return None;
                }
            }
        }
    } else {
        let raw = msg.get("text").and_then(Value::as_str).unwrap_or("");
        if raw.trim().is_empty() || !parse_emoji_text_segment(raw, channel, &mut items) {
            return None;
        }
    }

    if (1..=3).contains(&items.len()) {
        Some(items)
    } else {
        None
    }
}
