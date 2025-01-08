use browser::browser::Browser;
use client::client::Client;
use crossbeam_channel::unbounded;
use crossbeam_channel::{select_biased, Receiver, Sender};
use eframe::egui;
use eframe::App;
use log::info;
use postcard::to_allocvec;
use queues::CircularBuffer;
use queues::IsQueue;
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

    // Simulate browser receiving ContentResponse from Client
    const SERVER_ID: u8 = 72;
    thread::spawn(move || {
        message_receiver_tx.send((
            SERVER_ID,
            to_allocvec(&ContentResponse::Content(
                "file.png".to_string(),
                ContentType::Image,
                ROOVERI_LOGO.to_vec(),
            )).unwrap(),
        ));
    });

    //    // Simulate browser receiving ContentResponse from Client
    //    const SERVER_ID: u8 = 72;
    //    thread::spawn(move || {
    //        let text = "This is an example text in RRML, the complete documentation
    //is available at [12/docs.rrml], and some examples are available
    //at [13/examples.rrml]. Other pages are reachable by exploring
    //the network.";
    //        message_receiver_tx.send((
    //            SERVER_ID,
    //            to_allocvec(&ContentResponse::Content("file.txt".to_string(), ContentType::Text, text.as_bytes().to_vec())).unwrap(),
    //        ));
    //    });

    //thread::spawn(move || {
    eframe::run_native("Browser", options, Box::new(|cc| Ok(Box::new(browser))));
    //});
}
