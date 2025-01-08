use crate::browser::egui::CentralPanel;
use crate::browser::egui::Color32;
use crate::browser::egui::Image;
use crate::browser::egui::Key;
use crate::browser::egui::Label;
use crate::browser::egui::Pos2;
use crate::browser::egui::RichText;
use crossbeam_channel::{select_biased, Receiver, Sender};
use eframe::egui;
use eframe::App;
use log::info;
use postcard::{from_bytes, to_allocvec};
use queues::CircularBuffer;
use queues::IsQueue;
use regex::Regex;
use rust_roveri_api::ClientCommand;
use rust_roveri_api::ContentId;
use rust_roveri_api::ContentRequest;
use rust_roveri_api::ContentResponse;
use rust_roveri_api::ContentType;
use rust_roveri_api::ServerType;
use rust_roveri_api::{ContentName, FloodId, FragmentId, GuiMessage, SessionId};
use std::collections::hash_map::Entry;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::thread;
use std::time::Duration;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
    FRAGMENT_DSIZE,
};
use image::ImageReader;
use image::GenericImageView;


#[derive(Clone)]
enum BrowserState {
    Idle(IdlePage),
    Loading(LoadingPage),
    Error(ErrorPage),
    Content(ContentPage),
}

type Query = String;

#[derive(Clone)]
enum BrowserEvent {
    Visit(Query),
    SetState(BrowserState),
}

type BrowserEvents = CircularBuffer<BrowserEvent>;

pub struct Browser {
    message_sender: Sender<GuiMessage>,
    message_receiver: Receiver<GuiMessage>,
    query: Query,
    state: BrowserState,
    events: CircularBuffer<BrowserEvent>,
}

const BUFFER_LEN: usize = 1024;

impl Browser {
    pub fn new(message_sender: Sender<GuiMessage>, message_receiver: Receiver<GuiMessage>) -> Self {
        Self {
            message_sender,
            message_receiver,
            query: String::new(),
            state: BrowserState::Idle(IdlePage::new()),
            events: CircularBuffer::new(BUFFER_LEN),
        }
    }

    fn send_request(&mut self) -> BrowserState {
        let Some((id, address)) = self.query.split_once('/') else {
            return BrowserState::Error(ErrorPage::new(
                "Malformed address, the address should be formatted like this <NodeId>/<ContentName>"
                .to_string(),
            ));
        };

        let Ok(id) = id.parse::<u8>() else {
            return BrowserState::Error(ErrorPage::new(format!("{} is not a <NodeId>", id)));
        };

        let Ok(address) = to_allocvec(address) else {
            return BrowserState::Error(ErrorPage::new(
                "Could not serialize the specified <ContentName>".to_string(),
            ));
        };

        self.message_sender.send((id, address));
        BrowserState::Loading(LoadingPage::new())
    }

    fn handle_response(&mut self, sender: NodeId, response: Vec<u8>) -> BrowserState {
        if let Ok(response) = from_bytes::<ContentResponse>(&response) {
            BrowserState::Content(ContentPage::new(sender, response))
        } else {
            BrowserState::Error(ErrorPage::new(format!(
                "Malformed response received by <NodeId> {}",
                sender
            )))
        }
    }
}

impl App for Browser {
    fn update(&mut self, ctx: &egui::Context, frame: &mut eframe::Frame) {
        // Draw search bar
        egui::TopBottomPanel::top("Search bar").show(ctx, |ui| {
            ui.horizontal(|ui| {
                if ui.button("Prev").clicked() {}
                if ui.button("Next").clicked() {}
                ui.text_edit_singleline(&mut self.query);
                if ctx.input(|i| i.key_pressed(Key::Enter)) || ui.button("Search").clicked() {
                    let state = self.send_request();
                    self.events.add(BrowserEvent::SetState(state));
                }
            });
        });

        // Draw main page
        match &mut self.state {
            BrowserState::Idle(page) => page.ui(&mut self.events, ctx),
            BrowserState::Loading(page) => page.ui(&mut self.events, ctx),
            BrowserState::Error(page) => page.ui(&mut self.events, ctx),
            BrowserState::Content(page) => page.ui(&mut self.events, ctx),
        };

        // Try to read messages (add state to queue to maintain the same order)
        if let Ok((server, response)) = self.message_receiver.try_recv() {
            let state = self.handle_response(server, response);
            self.events.add(BrowserEvent::SetState(state));
        }

        // Apply changes
        while let Ok(event) = self.events.remove() {
            match event {
                BrowserEvent::Visit(query) => {
                    self.query = query;
                    self.state = self.send_request();
                }
                BrowserEvent::SetState(state) => {
                    self.state = state;
                }
            }
        }
    }
}

#[derive(Clone)]
struct IdlePage {}

impl IdlePage {
    fn new() -> Self {
        Self {}
    }

    fn ui(&self, events: &mut BrowserEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Welcome");
        });
    }
}

#[derive(Clone)]
struct LoadingPage {}

impl LoadingPage {
    fn new() -> Self {
        Self {}
    }

    fn ui(&self, events: &mut BrowserEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.spinner();
        });
    }
}

#[derive(Clone)]
struct ErrorPage {
    message: String,
}

impl ErrorPage {
    fn new(message: String) -> Self {
        Self { message }
    }

    fn ui(&self, events: &mut BrowserEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("ERROR");
            ui.label(self.message.clone());
        });
    }
}

#[derive(Clone)]
struct ContentPage {
    // The server of which content is currently being displayed
    server: NodeId,
    // The content that is currently being displayed
    content: ContentResponse,
}

impl ContentPage {
    fn new(server: NodeId, content: ContentResponse) -> Self {
        Self { server, content }
    }

    fn ui(&self, events: &mut BrowserEvents, ctx: &egui::Context) {
        match &self.content {
            ContentResponse::List(addresses) => self.show_list(events, addresses, ctx),
            ContentResponse::Content(address, content_type, content) => {
                self.show_content(events, content_type, content, ctx);
            }
            ContentResponse::ContentNotFound(address) => {
                self.show_content_not_found(events, address);
            }
        }
    }

    fn show_list(
        &self,
        events: &mut BrowserEvents,
        addresses: &Vec<ContentName>,
        ctx: &egui::Context,
    ) {
        egui::CentralPanel::default().show(ctx, |ui| {
            for address in addresses {
                if ui.link(address).clicked() {
                    events.add(BrowserEvent::Visit(query(self.server, address)));
                }
            }
        });
    }

    fn show_content(
        &self,
        events: &mut BrowserEvents,
        content_type: &ContentType,
        content: &Vec<u8>,
        ctx: &egui::Context,
    ) {
        match content_type {
            ContentType::Text => {
                if let Ok(text) = String::from_utf8(content.to_vec()) {
                    self.show_text_content(events, text, ctx);
                } else {
                    events.add(BrowserEvent::SetState(BrowserState::Error(ErrorPage::new(
                        format!("Text content is not utf8"),
                    ))));
                }
            }

            ContentType::Image => self.show_image_content(content, ctx),

            ContentType::Audio => todo!("Audio format not supported"),
        }
    }

    fn show_text_content(&self, events: &mut BrowserEvents, text: String, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            let re = Regex::new(r"\[(\d+/\S+)\]").unwrap();
            let mut start = 0;
            ui.horizontal_wrapped(|ui| {
                for caps in re.captures_iter(&text) {
                    if let Some(needle) = caps.get(1) {
                        ui.label(&text[start..needle.start() - 1]);
                        if ui.link(needle.as_str()).clicked() {
                            events.add(BrowserEvent::Visit(needle.as_str().to_string()));
                        }
                        start = needle.end() + 1;
                    }
                }
                ui.label(&text[start..]);
            });
        });
    }

    fn show_image_content(&self, bytes: &[u8], ctx: &egui::Context) {
        if let Ok(Ok(image)) = ImageReader::new(std::io::Cursor::new(bytes))
            .with_guessed_format()
                .and_then(|reader| Ok(reader.decode()))
        {
            let size = image.dimensions();
            let rgba = image.to_rgba8();
            let color_image = egui::ColorImage::from_rgba_unmultiplied(
                [size.0 as usize, size.1 as usize],
                &rgba,
            );
            let texture = ctx.load_texture("image", color_image, egui::TextureOptions::default());
            egui::CentralPanel::default().show(ctx, |ui| {
                ui.image(&texture);
            });
        }
    }

    fn show_content_not_found(&self, events: &mut BrowserEvents, address: &ContentName) {
        events.add(BrowserEvent::SetState(BrowserState::Error(ErrorPage::new(
            format!("Content {} not found", address),
        ))));
    }
}

fn query(server: NodeId, address: &ContentName) -> Query {
    format!("{}/{}", server, address)
}
