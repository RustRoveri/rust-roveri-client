use browser::browser::Browser;
use client::client::Client;
use crossbeam_channel::unbounded;
use crossbeam_channel::{select_biased, Receiver, Sender};
use eframe::egui;
use postcard::{from_bytes, to_allocvec};
use rust_roveri::RustRoveri;
use rust_roveri_api::ClientCommand;
use rust_roveri_api::ClientEvent;
use rust_roveri_api::ContentRequest;
use rust_roveri_api::ContentResponse;
use rust_roveri_api::ContentType;
use rust_roveri_api::ServerCommand;
use rust_roveri_api::ServerEvent;
use rust_roveri_api::ServerType;
use rust_roveri_api::{ContentId, FloodId, FragmentId, GuiMessage, SessionId};
use server::Server;
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::path::PathBuf;
use std::thread;
use std::time::Duration;
use wg_2024::controller::DroneCommand;
use wg_2024::controller::DroneEvent;
use wg_2024::drone::Drone;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
    FRAGMENT_DSIZE,
};

struct MyApp {
    browser: Browser,
}

impl MyApp {
    fn new(browser: Browser) -> Self {
        Self { browser }
    }
}

impl eframe::App for MyApp {
    fn update(&mut self, ctx: &egui::Context, frame: &mut eframe::Frame) {
        egui::Window::new("Browser")
            .resizable(true)
            .collapsible(true)
            .show(ctx, |ui| {
                self.browser.ui(ctx, ui);
            });
    }
}

fn main() {
    // Create browser
    let (message_sender_tx, message_sender_rx) = unbounded();
    let (message_receiver_tx, message_receiver_rx) = unbounded();
    let browser = Browser::new(message_sender_tx.clone(), message_receiver_rx);
    let my_app = MyApp::new(browser);

    // Create client channels
    const CLIENT_ID: NodeId = 70;
    let (packet_recv_tx_client, packet_recv_rx_client) = unbounded::<Packet>();
    let (command_recv_tx_client, command_recv_rx_client) = unbounded::<ClientCommand>();
    let (event_send_tx_client, event_send_rx_client) = unbounded::<ClientEvent>();

    // Create drone 1 channels
    const DRONE_1_ID: NodeId = 71;
    let (controller_send_tx_1, _controller_send_rx_1) = unbounded::<DroneEvent>();
    let (controller_recv_tx_1, controller_recv_rx_1) = unbounded::<DroneCommand>();
    let (packet_recv_tx_1, packet_recv_rx_1) = unbounded::<Packet>();

    // Create server channels
    const SERVER_ID: NodeId = 72;
    let (packet_recv_tx_server, packet_recv_rx_server) = unbounded::<Packet>();
    let (s00, r01) = unbounded::<ServerCommand>();
    let (s10, r11) = unbounded::<ServerEvent>();

    // Create client
    let mut client = Client::new(
        CLIENT_ID,
        packet_recv_rx_client,
        command_recv_rx_client,
        event_send_tx_client,
        message_sender_rx,
        message_receiver_tx,
    );
    let client_handle = thread::spawn(move || {
        client.run();
    });
    command_recv_tx_client
        .send(ClientCommand::AddDrone(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
        ))
        .expect("Cannot add drone 1 to client neighbors");

    // Create drone 1
    let packet_send_1 = HashMap::new();
    let mut drone_1 = RustRoveri::new(
        DRONE_1_ID,
        controller_send_tx_1,
        controller_recv_rx_1,
        packet_recv_rx_1.clone(),
        packet_send_1,
        0.999,
    );
    let handle_1 = thread::spawn(move || drone_1.run());
    controller_recv_tx_1
        .send(DroneCommand::AddSender(
            CLIENT_ID,
            packet_recv_tx_client.clone(),
        ))
        .expect("Cant add client to drone 1 neighbors");
    controller_recv_tx_1
        .send(DroneCommand::AddSender(
            SERVER_ID,
            packet_recv_tx_server.clone(),
        ))
        .expect("Cant add client to drone 1 neighbors");

    // Create server
    let mut server = Server::new(
        SERVER_ID,
        r01,
        packet_recv_rx_server,
        s10,
        ServerType::ContentText,
        //ServerType::ContentMedia,
        //ServerType::Chat,
    );
    let server_handle = thread::spawn(move || {
        server.run();
    });
    s00.send(ServerCommand::AddDrone(
        DRONE_1_ID,
        packet_recv_tx_1.clone(),
    ));
    s00.send(ServerCommand::SetMediaPath(PathBuf::from(".")));

    let options = eframe::NativeOptions::default();
    eframe::run_native("Browser", options, Box::new(|cc| Ok(Box::new(my_app))));
}
