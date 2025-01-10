use browser::browser::Browser;
use client::client::Client;
use crossbeam_channel::unbounded;
use crossbeam_channel::{select_biased, Receiver, Sender};
use eframe::egui;
use eframe::App;
use log::info;
use postcard::to_allocvec;
use rust_roveri_api::ClientCommand;
use rust_roveri_api::ContentResponse;
use rust_roveri_api::ContentType;
use rust_roveri_api::{ContentId, FloodId, FragmentId, GuiMessage, SessionId};
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::thread;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
    FRAGMENT_DSIZE,
};

const ROOVERI_LOGO: &[u8] = include_bytes!("../../resources/rooveri.png");

fn main() {
    let options = eframe::NativeOptions::default();

    // Create browser
    let (message_sender_tx, message_sender_rx) = unbounded();
    let (message_receiver_tx, message_receiver_rx) = unbounded();
    let browser = Browser::new(message_sender_tx, message_receiver_rx);

    //// Simulate browser receiving ContentResponse from Client
    //const SERVER_ID: u8 = 72;
    //thread::spawn(move || {
    //    message_receiver_tx.send((
    //        SERVER_ID,
    //        to_allocvec(&ContentResponse::Content(
    //            "file.png".to_string(),
    //            ContentType::Image,
    //            ROOVERI_LOGO.to_vec(),
    //        )).unwrap(),
    //    ));
    //});

    // Simulate browser receiving ContentResponse from Client
    const SERVER_ID: u8 = 72;
    thread::spawn(move || {
        let text = "Lorem ipsum odor amet, consectetuer adipiscing elit. Ligula sed suspendisse egestas proin tempus faucibus neque quam ante. Magna tellus sem enim facilisi aliquam sit luctus molestie odio? Hendrerit nulla inceptos tortor nunc tristique inceptos quam ridiculus. Mi fames lacus, lacus aliquam dapibus tortor libero sollicitudin. Ligula fames orci natoque eget eu fringilla. Nostra tincidunt libero cras blandit vestibulum ac blandit. Phasellus malesuada dictum mus risus magnis varius turpis.

Ligula orci porttitor cubilia ex interdum malesuada euismod leo malesuada. Consectetur phasellus dignissim penatibus dis lorem vel molestie elit. Platea molestie dolor tristique egestas magnis fringilla. Inceptos leo imperdiet nunc fermentum aliquet. Molestie torquent montes feugiat elementum ullamcorper. Ipsum consequat parturient sagittis; libero iaculis duis. Adipiscing vulputate aenean dictumst tristique blandit viverra. Scelerisque a tincidunt aptent; ornare est litora.

Elementum phasellus sagittis mauris non ultricies suscipit sodales taciti. Placerat ad scelerisque est lectus litora maecenas dignissim sapien donec. Nostra class scelerisque pretium sed ridiculus. Tellus imperdiet integer nisl quisque rutrum nullam; dui eros tortor. Mus habitant volutpat posuere dapibus facilisis dictum feugiat. Consequat maximus parturient diam molestie libero blandit, pretium ex. Mus ultricies suspendisse eu; pulvinar nam lacinia dis.

Condimentum nisl tempus senectus semper volutpat. Non torquent vitae class sapien nascetur fringilla. Congue pretium fermentum ornare; torquent condimentum nunc. In imperdiet congue consectetur morbi parturient libero. Proin diam lacinia orci ante sed molestie ut. Consectetur sem tempus feugiat imperdiet proin imperdiet mi. Duis mauris lobortis commodo class; ultricies leo adipiscing dui. Augue nec dapibus mi scelerisque dapibus lectus facilisis.

Feugiat proin habitant id, ornare imperdiet integer. Sapien fringilla lacinia pulvinar eros id venenatis quis. Habitasse fusce class nec magnis vestibulum. Nec cubilia leo in; bibendum aliquet sem. Magna quisque faucibus orci habitasse conubia. Sapien torquent cras ultricies, sed neque laoreet. Malesuada himenaeos magna id dolor nam ultrices. Lobortis interdum morbi ultrices porta aenean ultrices. Urna metus dapibus ad id, dis tempor egestas dignissim.

Sed torquent quis curabitur quam efficitur id. Risus torquent fusce massa vehicula faucibus; nec odio. Libero ligula vulputate eros inceptos morbi phasellus felis. Dictum ut massa nibh vitae duis. Vehicula per in ex dis feugiat himenaeos. Nostra mollis erat fames natoque tellus tristique. Massa ligula feugiat ullamcorper quis senectus inceptos. Laoreet feugiat mi, dapibus tempus lectus justo aliquet id.

Netus nibh efficitur diam dignissim neque. Netus nulla duis nec ornare magna eget? Odio ornare imperdiet placerat velit aptent habitant. Adipiscing varius tortor fringilla natoque pharetra. Cursus luctus ultricies ante odio accumsan. Posuere aliquet curae inceptos donec praesent.

Libero nec metus laoreet vestibulum maximus natoque consequat. Elit eget posuere ex pulvinar ornare lacinia eget. Urna eros eu quisque fames, phasellus enim velit. Maximus ante id risus integer nec venenatis dolor. Venenatis sodales vel sit est lacus. Senectus mi eleifend habitant porta aliquam neque bibendum.

Porttitor quisque eget consectetur vitae cras hac ornare posuere lobortis. Erat nec feugiat est placerat, gravida pellentesque. Cras massa augue elementum habitant tristique conubia sapien sagittis. Efficitur velit dis ultricies fringilla, ridiculus nascetur proin nisi. Nascetur luctus hac facilisis mus, erat auctor bibendum quis nascetur. Non etiam dis pharetra cubilia integer consectetur non egestas. Eleifend posuere sodales, vestibulum hendrerit vel vulputate enim.

Nullam mus pellentesque imperdiet hendrerit metus. Magna interdum hendrerit non vel turpis magnis est ultrices. Interdum curae nulla maximus condimentum tortor gravida? Libero ac morbi enim elementum sapien duis facilisis pulvinar? Adipiscing dictumst sollicitudin commodo; vel morbi orci sapien. Sem scelerisque eu cras semper ultricies dignissim? Hac suscipit porta lectus dui fames. Vel proin pharetra consequat porttitor mus vulputate parturient mattis. Maecenas himenaeos ante netus vel cras odio aptent mus. Phasellus dignissim habitasse elit magna et, id felis.";
        message_receiver_tx.send((
                SERVER_ID,
                to_allocvec(&ContentResponse::Content("file.txt".to_string(), ContentType::Text, text.as_bytes().to_vec())).unwrap(),
        ));
    });

    //thread::spawn(move || {
    eframe::run_native("Browser", options, Box::new(|cc| Ok(Box::new(browser))));
    //});
}
